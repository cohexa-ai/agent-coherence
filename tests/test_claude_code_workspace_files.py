# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Reading, staging and replacing a workspace file from the workspace root
one component at a time, following no link and never entering the
coordinator's state directory."""

from __future__ import annotations

import os
import threading
from collections.abc import Callable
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
