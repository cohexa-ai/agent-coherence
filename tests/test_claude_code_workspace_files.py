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

import ccs.adapters.claude_code.workspace_files as workspace_files
from ccs.adapters.claude_code.regular_file import NotRegularFile
from ccs.adapters.claude_code.state_dir import is_state_name
from ccs.adapters.claude_code.workspace_files import (
    read_workspace_file,
    remove_workspace_file,
    replace_workspace_file,
    stage_workspace_file,
)
from ccs.core.exceptions import WORKSPACE_LINK_KIND, WORKSPACE_STATE_KIND, WorkspacePathRefused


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
        ("data/.coherence/x", False), (".coherence-old/x", False), ("x/.coherence", False), ("", False),
    ],
)
def test_a_state_name_is_the_state_directory_in_any_letter_case_at_the_root(name: str, expected: bool) -> None:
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
