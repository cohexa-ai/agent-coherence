# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Reading, staging and replacing a workspace file from the workspace root
one component at a time, following no link and never entering the
coordinator's state directory."""

from __future__ import annotations

import os
import stat
import threading
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

import ccs.adapters.claude_code.state_dir as state_dir
import ccs.adapters.claude_code.workspace_files as workspace_files
from ccs.adapters.claude_code.regular_file import NotRegularFile
from ccs.adapters.claude_code.state_dir import is_state_name
from ccs.adapters.claude_code.workspace_files import (
    read_workspace_file,
    remove_workspace_file,
    replace_workspace_file,
    stage_workspace_file,
)
from ccs.core.exceptions import (
    WORKSPACE_LINK_KIND,
    WORKSPACE_STATE_FILE_LINK_KIND,
    WORKSPACE_STATE_KIND,
    WorkspacePathRefused,
)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    workspace = tmp_path.resolve()
    (workspace / "a" / "b").mkdir(parents=True)
    (workspace / "a" / "b" / "f.md").write_bytes(b"old")
    (workspace / ".coherence").mkdir()
    (workspace / ".coherence" / "probe.txt").write_bytes(b"state")
    return workspace


def _write(root: Path, rel: str, data: bytes) -> None:
    replace_workspace_file(root, rel, stage_workspace_file(root, rel, data))


@pytest.mark.parametrize(
    "name, expected",
    [
        (".coherence", True), (".coherence/x", True), (".Coherence/x/y", True), (".COHERENCE", True),
        ("data/.coherence/x", True), (".coherence-old/x", False), ("x/.coherence", True), ("", False),
    ],
)
def test_a_state_name_is_a_state_directory_in_any_letter_case_at_any_depth(name: str, expected: bool) -> None:
    assert is_state_name(name) is expected


def test_a_file_is_read_staged_and_replaced_through_real_directories(root: Path) -> None:
    assert read_workspace_file(root, "a/b/f.md") == b"old"

    _write(root, "a/b/f.md", b"new")

    assert (root / "a" / "b" / "f.md").read_bytes() == b"new"
    assert [entry for entry in os.listdir(root / "a" / "b")] == ["f.md"]


def test_missing_directories_are_made_for_a_new_file(root: Path) -> None:
    _write(root, "a/new/deeper/g.md", b"new")

    assert (root / "a" / "new" / "deeper" / "g.md").read_bytes() == b"new"


@pytest.mark.parametrize("link_at", ["a", "a/b", "a/b/f.md"])
def test_a_link_at_any_component_is_refused(root: Path, link_at: str) -> None:
    os.rename(root / link_at, root / f"{link_at}.real")
    os.symlink(Path(f"{link_at}.real").name, root / link_at)

    with pytest.raises(WorkspacePathRefused) as read_refused:
        read_workspace_file(root, "a/b/f.md")
    if link_at != "a/b/f.md":
        with pytest.raises(WorkspacePathRefused) as stage_refused:
            stage_workspace_file(root, "a/b/f.md", b"new")
        assert stage_refused.value.kind == WORKSPACE_LINK_KIND

    assert read_refused.value.kind == WORKSPACE_LINK_KIND


def test_a_state_name_is_refused_before_anything_is_opened(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    opened: list[object] = []
    real_open = os.open
    monkeypatch.setattr(workspace_files.os, "open", lambda *args, **kwargs: opened.append(args) or real_open(*args, **kwargs))
    for call in (
        lambda: read_workspace_file(root, ".coherence/probe.txt"),
        lambda: stage_workspace_file(root, ".COHERENCE/probe.txt", b"new"),
        lambda: replace_workspace_file(root, ".coherence/probe.txt", "x.tmp"),
    ):
        with pytest.raises(WorkspacePathRefused) as refused:
            call()
        assert refused.value.kind == WORKSPACE_STATE_KIND
    assert opened == []
    assert (root / ".coherence" / "probe.txt").read_bytes() == b"state"


def test_a_link_put_where_a_missing_directory_is_made_is_never_followed(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``mkdir`` never follows a link at its last component, and the walk
    enters what it made without following one."""
    real_mkdir = os.mkdir

    def plant_then_mkdir(name: str, *args: object, **kwargs: object) -> None:
        os.symlink(".coherence", name, dir_fd=kwargs["dir_fd"])
        real_mkdir(name, *args, **kwargs)

    monkeypatch.setattr(workspace_files.os, "mkdir", plant_then_mkdir)

    with pytest.raises(WorkspacePathRefused) as refused:
        stage_workspace_file(root, "new/sub/g.md", b"new")

    assert refused.value.kind == WORKSPACE_LINK_KIND
    assert os.listdir(root / ".coherence") == ["probe.txt"]


def test_a_file_is_removed_and_a_link_at_its_name_is_removed_not_followed(root: Path) -> None:
    os.symlink("../../.coherence/probe.txt", root / "a" / "b" / "lnk")

    remove_workspace_file(root, "a/b/lnk")
    remove_workspace_file(root, "a/b/f.md")

    assert os.listdir(root / "a" / "b") == []
    assert (root / ".coherence" / "probe.txt").read_bytes() == b"state"


def test_a_remove_through_a_link_is_refused(root: Path) -> None:
    os.rename(root / "a" / "b", root / "a" / "b.real")
    os.symlink("b.real", root / "a" / "b")

    with pytest.raises(WorkspacePathRefused) as refused:
        remove_workspace_file(root, "a/b/f.md")

    assert refused.value.kind == WORKSPACE_LINK_KIND
    assert (root / "a" / "b.real" / "f.md").read_bytes() == b"old"


@pytest.mark.parametrize("flag", ["O_NOFOLLOW", "O_DIRECTORY"])
def test_a_platform_without_the_open_flags_opens_nothing(root: Path, monkeypatch: pytest.MonkeyPatch, flag: str) -> None:
    """No fallback opens a file by its path."""
    monkeypatch.delattr(workspace_files.os, flag)

    with pytest.raises(NotImplementedError):
        read_workspace_file(root, "a/b/f.md")
    with pytest.raises(NotImplementedError):
        stage_workspace_file(root, "a/new/g.md", b"new")

    assert not (root / "a" / "new").exists()


def test_the_root_itself_names_a_directory_not_a_file(root: Path) -> None:
    for call in (
        lambda: read_workspace_file(root, "."),
        lambda: stage_workspace_file(root, ".", b"new"),
        lambda: replace_workspace_file(root, ".", "x.tmp"),
        lambda: remove_workspace_file(root, "."),
    ):
        with pytest.raises(IsADirectoryError):
            call()
    assert sorted(os.listdir(root)) == [".coherence", "a"]


def test_the_state_directory_is_refused_by_identity_under_another_name(tmp_path: Path) -> None:
    """``.coherence`` may itself be a link to a real directory; that directory
    is refused under its own spelling."""
    workspace = tmp_path.resolve()
    (workspace / "data" / "state").mkdir(parents=True)
    (workspace / "data" / "state" / "probe.txt").write_bytes(b"state")
    os.symlink("data/state", workspace / ".coherence")

    for call in (
        lambda: read_workspace_file(workspace, "data/state/probe.txt"),
        lambda: stage_workspace_file(workspace, "data/state/probe.txt", b"new"),
        lambda: stage_workspace_file(workspace, "data/state/sub/new.txt", b"new"),
    ):
        with pytest.raises(WorkspacePathRefused) as refused:
            call()
        assert refused.value.kind == WORKSPACE_STATE_KIND
    assert (workspace / "data" / "state" / "probe.txt").read_bytes() == b"state"
    assert not (workspace / "data" / "state" / "sub").exists()


def test_the_staging_file_is_created_exclusively_and_never_through_a_link(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workspace_files.secrets, "token_hex", lambda _size: "fixed")
    os.symlink("../../.coherence/probe.txt", root / "a" / "b" / "f.md.fixed.tmp")

    with pytest.raises(FileExistsError):
        stage_workspace_file(root, "a/b/f.md", b"new")

    assert (root / ".coherence" / "probe.txt").read_bytes() == b"state"
    assert (root / "a" / "b" / "f.md").read_bytes() == b"old"


def test_each_staging_file_has_a_fresh_name(root: Path) -> None:
    first = stage_workspace_file(root, "a/b/f.md", b"one")
    second = stage_workspace_file(root, "a/b/f.md", b"two")

    assert first != second
    assert first.startswith("f.md.") and first.endswith(".tmp")


def test_a_replace_that_fails_removes_its_staging_file(root: Path) -> None:
    staged = stage_workspace_file(root, "a/b/f.md", b"new")
    (root / "a" / "b" / "f.md").unlink()
    (root / "a" / "b" / "f.md").mkdir()

    with pytest.raises(OSError):
        replace_workspace_file(root, "a/b/f.md", staged)

    assert staged not in os.listdir(root / "a" / "b")


def _outcome_within(seconds: float, call: Callable[[], object], fifo: Path) -> list[object]:
    """What ``call`` returned or raised, run in a thread. A call still blocked
    after ``seconds`` is let go by opening ``fifo`` for writing, and answers
    ``[]``."""
    outcome: list[object] = []

    def run() -> None:
        try:
            outcome.append(call())
        except BaseException as exc:  # noqa: BLE001 - the test reads what was raised
            outcome.append(exc)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(seconds)
    if worker.is_alive():
        os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))
        worker.join(seconds)
        return []
    return outcome


def test_a_fifo_is_refused_without_blocking(root: Path) -> None:
    fifo = root / "a" / "b" / "pipe"
    os.mkfifo(fifo)

    outcome = _outcome_within(5, lambda: read_workspace_file(root, "a/b/pipe"), fifo)

    assert len(outcome) == 1 and isinstance(outcome[0], NotRegularFile)


def test_a_missing_file_is_absent_not_refused(root: Path) -> None:
    with pytest.raises(FileNotFoundError):
        read_workspace_file(root, "a/b/missing.md")
    with pytest.raises(FileNotFoundError):
        read_workspace_file(root, "a/missing/f.md")
    with pytest.raises(FileNotFoundError):
        replace_workspace_file(root, "a/missing/f.md", "f.md.x.tmp")

    assert not (root / "a" / "missing").exists()


def test_a_state_name_is_refused_while_no_state_directory_exists(tmp_path: Path) -> None:
    """Before any coordinator made ``.coherence`` the walk has no directory
    to compare with, and the name alone refuses it: nothing is made there."""
    workspace = tmp_path.resolve()

    with pytest.raises(WorkspacePathRefused) as refused:
        stage_workspace_file(workspace, ".Coherence/strict_mode.yaml", b"new")

    assert refused.value.kind == WORKSPACE_STATE_KIND
    assert os.listdir(workspace) == []


def test_a_staging_write_that_fails_leaves_no_file(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def failing_fsync(_fd: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(workspace_files.os, "fsync", failing_fsync)

    with pytest.raises(OSError, match="No space"):
        stage_workspace_file(root, "a/b/f.md", b"new")

    assert os.listdir(root / "a" / "b") == ["f.md"]


@pytest.mark.parametrize("staged", ["../f.md.x.tmp", "b/f.md.x.tmp", ".coherence", "", "."])
def test_a_staged_file_is_named_by_its_own_name_only(root: Path, staged: str) -> None:
    with pytest.raises(ValueError):
        replace_workspace_file(root, "a/b/f.md", staged)

    assert (root / "a" / "b" / "f.md").read_bytes() == b"old"


@pytest.mark.parametrize("rel", ["", "a/../b", "a//b", "a/./b", "/a/b", "a/b/", "./a"])
def test_a_name_that_is_not_a_resolved_relative_path_is_a_caller_error(root: Path, rel: str) -> None:
    with pytest.raises(ValueError):
        read_workspace_file(root, rel)


# --- another name for a state file --------------------------------------------


def _count_listings(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Every listing of a directory the check makes, by its argument."""
    listed: list[object] = []
    real = os.scandir

    def counting(path: object = ".") -> object:
        listed.append(path)
        return real(path)  # type: ignore[arg-type]

    monkeypatch.setattr(state_dir.os, "scandir", counting)
    return listed


def _read_refused_as_state_file_link(root: Path, rel: str) -> None:
    with pytest.raises(WorkspacePathRefused) as refused:
        read_workspace_file(root, rel)
    assert refused.value.kind == WORKSPACE_STATE_FILE_LINK_KIND


def test_another_name_for_a_state_file_is_refused_on_the_opened_file(root: Path) -> None:
    os.link(root / ".coherence" / "probe.txt", root / "a" / "b" / "t.md")

    _read_refused_as_state_file_link(root, "a/b/t.md")


def test_a_file_with_one_name_is_read_without_listing_the_state_directory(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    listed = _count_listings(monkeypatch)

    assert read_workspace_file(root, "a/b/f.md") == b"old"
    assert listed == []


def test_an_ordinary_hard_linked_file_is_read(root: Path) -> None:
    os.link(root / "a" / "b" / "f.md", root / "a" / "g.md")

    assert read_workspace_file(root, "a/g.md") == b"old"


def test_a_name_removed_after_the_open_does_not_hide_a_state_file(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Once the workspace name is gone the opened file has one name left, the
    state directory's, so its link count alone cannot clear it."""
    os.link(root / ".coherence" / "probe.txt", root / "a" / "b" / "t.md")
    real = workspace_files._require_regular

    def unlink_then_check(fd: int, rel: str) -> os.stat_result:
        os.unlink(root / "a" / "b" / "t.md")
        return real(fd, rel)

    monkeypatch.setattr(workspace_files, "_require_regular", unlink_then_check)

    _read_refused_as_state_file_link(root, "a/b/t.md")


def test_the_look_before_the_open_clears_only_the_file_it_saw(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The name looked at one single-name file; by the open it names a state
    file, whose workspace name is gone again by the check. The opened file
    counts one link, but it is not the file the look saw, so it is compared."""
    real_open, real_check = workspace_files._open_in, workspace_files._require_regular
    name = root / "a" / "b" / "f.md"

    def swap_then_open(parent_fd: int, leaf: str, flags: int) -> int:
        if leaf == "f.md":
            os.unlink(name)
            os.link(root / ".coherence" / "probe.txt", name)
        return real_open(parent_fd, leaf, flags)

    def unlink_then_check(fd: int, rel: str) -> os.stat_result:
        os.unlink(name)
        return real_check(fd, rel)

    monkeypatch.setattr(workspace_files, "_open_in", swap_then_open)
    monkeypatch.setattr(workspace_files, "_require_regular", unlink_then_check)

    _read_refused_as_state_file_link(root, "a/b/f.md")


def _fail_leaf_stat(monkeypatch: pytest.MonkeyPatch, leaf: str) -> None:
    real = os.stat

    def failing(path: object, *args: object, dir_fd: int | None = None, follow_symlinks: bool = True) -> object:
        if path == leaf and not follow_symlinks:
            raise PermissionError(13, "denied")
        return real(path, *args, dir_fd=dir_fd, follow_symlinks=follow_symlinks)  # type: ignore[arg-type]

    monkeypatch.setattr(workspace_files.os, "stat", failing)


def test_a_failed_look_at_the_name_before_the_open_never_skips_the_check(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    os.link(root / ".coherence" / "probe.txt", root / "a" / "b" / "t.md")
    _fail_leaf_stat(monkeypatch, "t.md")

    _read_refused_as_state_file_link(root, "a/b/t.md")


def test_a_failed_look_at_an_ordinary_name_still_reads_it(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _fail_leaf_stat(monkeypatch, "f.md")
    listed = _count_listings(monkeypatch)

    assert read_workspace_file(root, "a/b/f.md") == b"old"
    assert len(listed) == 1


def test_a_state_file_made_just_before_the_open_is_compared(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The state directory is listed after the file is opened, so a state
    file that did not exist when the read began is still compared."""
    real = workspace_files._open_in

    def replace_then_open(parent_fd: int, name: str, flags: int) -> int:
        if name == "f.md":
            (root / ".coherence" / "late.txt").write_bytes(b"late state")
            os.unlink(root / "a" / "b" / "f.md")
            os.link(root / ".coherence" / "late.txt", root / "a" / "b" / "f.md")
        return real(parent_fd, name, flags)

    monkeypatch.setattr(workspace_files, "_open_in", replace_then_open)

    _read_refused_as_state_file_link(root, "a/b/f.md")


_OTHER_USER, _OTHER_GROUP = 54320, 54321


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


@pytest.fixture
def usual_umask() -> Iterator[None]:
    previous = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(previous)


@pytest.mark.parametrize("mode", [0o755, 0o644, 0o600, 0o444, 0o666], ids=oct)
def test_a_write_keeps_the_mode_of_the_file_it_replaces(root: Path, usual_umask: None, mode: int) -> None:
    """``0o666`` is past the umask: the old file's mode is kept, not masked again."""
    target = root / "a" / "b" / "f.md"
    target.chmod(mode)

    _write(root, "a/b/f.md", b"new")

    assert (target.read_bytes(), oct(_mode(target))) == (b"new", oct(mode))


def test_a_new_file_takes_the_usual_mode_less_the_umask(root: Path) -> None:
    previous = os.umask(0o027)
    try:
        _write(root, "a/b/new.md", b"new")
    finally:
        os.umask(previous)

    assert oct(_mode(root / "a" / "b" / "new.md")) == oct(0o640)


@pytest.mark.parametrize("data", [b"new", b""], ids=["content", "empty"])
@pytest.mark.parametrize("mode", [0o4755, 0o2755], ids=oct)
def test_a_write_drops_the_set_id_bits(root: Path, usual_umask: None, mode: int, data: bytes) -> None:
    """As writing into the file in place does. An empty write puts nothing in
    the new file, so the system does not clear the bits by itself."""
    target = root / "a" / "b" / "f.md"
    target.chmod(mode)

    _write(root, "a/b/f.md", data)

    assert oct(_mode(target)) == oct(0o755)


@pytest.mark.parametrize("mode", [0o600, 0o755], ids=oct)
def test_the_staged_file_has_its_mode_before_any_content(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch, mode: int
) -> None:
    """Never more open than the file it replaces, from its creation on: a
    descriptor opened while it was would go on reading the new content."""
    (root / "a" / "b" / "f.md").chmod(mode)
    seen: list[str] = []
    real_open, real_write = os.open, os.write

    def recording_open(path: str, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if flags & os.O_CREAT:
            seen.append(f"created {oct(stat.S_IMODE(os.fstat(fd).st_mode))}")
        return fd

    def recording_write(fd: int, data: bytes) -> int:
        seen.append(f"written {oct(stat.S_IMODE(os.fstat(fd).st_mode))}")
        return real_write(fd, data)

    monkeypatch.setattr(workspace_files.os, "open", recording_open)
    monkeypatch.setattr(workspace_files.os, "write", recording_write)
    stage_workspace_file(root, "a/b/f.md", b"new")

    assert seen == ["created 0o600", f"written {oct(mode)}"]


class _OwnerFake:
    """The file ``f.md`` belongs to another user and group, and ``fchown``
    grants what ``grants`` names, or with ``ignored`` succeeds and changes
    nothing. What it was asked, with the mode the staged file had then, is in
    ``calls``."""

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, grants: str = "", old: tuple[int, int] = (_OTHER_USER, _OTHER_GROUP)
    ) -> None:
        self.calls: list[str] = []
        self._grants, self._old, self.given = grants, old, {}
        self._stat, self._fstat = os.stat, os.fstat
        for name in ("stat", "fstat", "fchown"):
            monkeypatch.setattr(workspace_files.os, name, getattr(self, name))

    def stat(self, path: object, *args: object, **kwargs: object) -> os.stat_result:
        info = self._stat(path, *args, **kwargs)
        return self._shown(info, *self._old) if path == "f.md" else info

    def fstat(self, fd: int) -> os.stat_result:
        info = self._fstat(fd)
        return self._shown(info, self.given.get("user", info.st_uid), self.given.get("group", info.st_gid))

    def fchown(self, fd: int, uid: int, gid: int) -> None:
        self.calls.append(f"{uid} {gid} {oct(stat.S_IMODE(self._fstat(fd).st_mode))}")
        name, value = ("group", gid) if uid == -1 else ("user", uid)
        if self._grants == "ignored":
            return
        if name not in self._grants:
            raise PermissionError(1, "Operation not permitted")
        self.given[name] = value

    @staticmethod
    def _shown(info: os.stat_result, uid: int, gid: int) -> os.stat_result:
        """A whole result: pytest calls ``os.fstat`` too, for its own files."""
        return os.stat_result([*info[:4], uid, gid, *info[6:]])


def test_a_write_keeps_the_files_group_and_owner(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The group is set while the file is still private, so its bits are never
    another group's. The owner goes last: only the owner may set a mode."""
    (root / "a" / "b" / "f.md").chmod(0o640)
    fake = _OwnerFake(monkeypatch, grants="user group")

    staged = stage_workspace_file(root, "a/b/f.md", b"new")

    assert fake.calls == [f"-1 {_OTHER_GROUP} 0o600", f"{_OTHER_USER} -1 0o640"]
    assert oct(_mode(root / "a" / "b" / staged)) == oct(0o640)


def test_an_owner_that_cannot_be_kept_does_not_fail_the_write(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a privileged process may give a file to another user."""
    (root / "a" / "b" / "f.md").chmod(0o640)
    _OwnerFake(monkeypatch, grants="group")

    staged = stage_workspace_file(root, "a/b/f.md", b"new")

    assert oct(_mode(root / "a" / "b" / staged)) == oct(0o640)


def test_an_owner_and_group_the_system_cannot_name_are_not_copied(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In a container, ``65534`` can stand for a user and a group of the host
    that have no number there. Giving the file to ``65534`` would work, and give
    it to the container's own ``nobody``. No setting to read means the default."""
    monkeypatch.setattr(workspace_files, "_KERNEL_SETTINGS", root / "absent")
    (root / "a" / "b" / "f.md").chmod(0o640)
    fake = _OwnerFake(monkeypatch, grants="user group", old=(65534, 65534))

    staged = stage_workspace_file(root, "a/b/f.md", b"new")

    assert fake.calls == []
    assert oct(_mode(root / "a" / "b" / staged)) == oct(0o600)


@pytest.mark.parametrize(
    "old, calls",
    [((_OTHER_USER, _OTHER_GROUP), []), ((65534, 65534), ["-1 65534 0o600", "65534 -1 0o640"])],
    ids=["the-set-numbers", "the-default"],
)
def test_the_number_shown_for_an_unnamed_owner_or_group_can_be_changed(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch, old: tuple[int, int], calls: list[str]
) -> None:
    """Linux has a setting for each. Once it is changed, ``65534`` is a user or
    group like any other."""
    (root / "overflowuid").write_text(f"{_OTHER_USER}\n")
    (root / "overflowgid").write_text(f"{_OTHER_GROUP}\n")
    monkeypatch.setattr(workspace_files, "_KERNEL_SETTINGS", root)
    (root / "a" / "b" / "f.md").chmod(0o640)
    fake = _OwnerFake(monkeypatch, grants="user group", old=old)

    stage_workspace_file(root, "a/b/f.md", b"new")

    assert fake.calls == calls


def test_a_group_the_new_file_already_has_keeps_its_bits(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shared directory can give its own group to every new file, also one
    that a container has no number for."""
    (root / "a" / "b" / "f.md").chmod(0o660)
    fake = _OwnerFake(monkeypatch, old=(_OTHER_USER, 65534))
    fake.given["group"] = 65534

    staged = stage_workspace_file(root, "a/b/f.md", b"new")

    assert oct(_mode(root / "a" / "b" / staged)) == oct(0o660)


@pytest.mark.parametrize("grants", ["", "ignored"], ids=["refused", "ignored"])
@pytest.mark.parametrize(
    "mode, left",
    [(0o640, 0o600), (0o660, 0o600), (0o750, 0o700), (0o664, 0o644), (0o755, 0o755), (0o604, 0o600)],
    ids=oct,
)
def test_a_group_that_cannot_be_kept_opens_the_file_to_nobody_new(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch, mode: int, left: int, grants: str
) -> None:
    """The new file has another group, and the old group's members now count as
    everyone else, so both get only what both had."""
    (root / "a" / "b" / "f.md").chmod(mode)
    _OwnerFake(monkeypatch, grants=grants)

    staged = stage_workspace_file(root, "a/b/f.md", b"new")

    assert oct(_mode(root / "a" / "b" / staged)) == oct(left)


def test_a_write_keeps_a_real_second_group(root: Path, usual_umask: None) -> None:
    target = root / "a" / "b" / "f.md"
    others = [group for group in os.getgroups() if group != target.stat().st_gid]
    if not others:
        pytest.skip("this user is in one group only")
    os.chown(target, -1, others[0])
    target.chmod(0o640)

    _write(root, "a/b/f.md", b"new")

    assert (target.stat().st_gid, oct(_mode(target))) == (others[0], oct(0o640))


def test_a_mode_that_cannot_be_set_writes_nothing(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refused(_fd: int, _mode: int) -> None:
        raise PermissionError(1, "Operation not permitted")

    (root / "a" / "b" / "f.md").chmod(0o640)
    monkeypatch.setattr(workspace_files.os, "fchmod", refused)

    with pytest.raises(PermissionError):
        stage_workspace_file(root, "a/b/f.md", b"new")

    assert os.listdir(root / "a" / "b") == ["f.md"]
    assert (root / "a" / "b" / "f.md").read_bytes() == b"old"


def test_a_mode_that_is_already_right_is_not_set_again(
    root: Path, usual_umask: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A filesystem that gives every file one mode can refuse any change."""
    def refused(_fd: int, _mode: int) -> None:
        raise PermissionError(1, "Operation not permitted")

    (root / "a" / "b" / "f.md").chmod(0o600)
    monkeypatch.setattr(workspace_files.os, "fchmod", refused)

    _write(root, "a/b/f.md", b"new")

    assert (root / "a" / "b" / "f.md").read_bytes() == b"new"


def test_a_link_at_the_files_name_lends_no_mode(root: Path, usual_umask: None) -> None:
    """Neither its own, which some systems open to everyone, nor its target's."""
    leaf = root / "a" / "b" / "f.md"
    leaf.unlink()
    (root / "elsewhere").touch(0o600)
    leaf.symlink_to(root / "elsewhere")

    staged = stage_workspace_file(root, "a/b/f.md", b"new")

    assert oct(_mode(root / "a" / "b" / staged)) == oct(0o644)


def test_a_mode_that_cannot_be_read_writes_nothing(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Not knowing the old mode is not the same as having no old file."""
    real_stat = os.stat

    def failing_stat(path: object, *args: object, **kwargs: object) -> os.stat_result:
        if path == "f.md":
            raise OSError(5, "Input/output error")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(workspace_files.os, "stat", failing_stat)

    with pytest.raises(OSError, match="Input/output"):
        stage_workspace_file(root, "a/b/f.md", b"new")

    assert os.listdir(root / "a" / "b") == ["f.md"]
