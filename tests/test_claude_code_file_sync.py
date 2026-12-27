# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The sync helpers that put a first key and a rotated key on stable storage.

A Linux run never reaches macOS's ``F_FULLFSYNC``, so these tests fake the
platform and ``fcntl`` to prove which call each platform makes; a run on
macOS makes the real call through the key tests.
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from ccs.adapters.claude_code import file_sync

SRC = Path(__file__).resolve().parents[1] / "src"

# A child process, so that hiding fcntl cannot touch this one. The checkout's
# src goes first on the path: the venv's editable install may name another
# checkout's ccs.
_IMPORT_WITHOUT_FCNTL = """
import json, sys
sys.path.insert(0, sys.argv[1])
sys.modules["fcntl"] = None
from ccs.adapters.claude_code import auth, file_sync
print(json.dumps({"fcntl_hidden": file_sync.fcntl is None, "files": [auth.__file__, file_sync.__file__]}))
"""


class _FcntlRecorder:
    """Stands in for ``fcntl``: records each call, and raises ``refusal`` if set."""

    F_FULLFSYNC = 51

    def __init__(self, refusal: OSError | None = None) -> None:
        self.calls: list[tuple[int, int]] = []
        self._refusal = refusal

    def fcntl(self, fd: int, op: int) -> int:
        self.calls.append((fd, op))
        if self._refusal is not None:
            raise self._refusal
        return 0


def _fake_platform(monkeypatch: pytest.MonkeyPatch, platform: str, recorder: _FcntlRecorder) -> list[int]:
    """Fake ``sys.platform`` and ``fcntl``; return the descriptors ``os.fsync`` is called with."""
    synced: list[int] = []
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(file_sync, "fcntl", recorder)
    monkeypatch.setattr(os, "fsync", synced.append)
    return synced


def _record_closes(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    real_close = os.close
    closed: list[int] = []

    def recording_close(fd: int) -> None:
        closed.append(fd)
        real_close(fd)

    monkeypatch.setattr(os, "close", recording_close)
    return closed


def _describe(fd: int) -> tuple[bool, bool, tuple[int, int]]:
    """Whether ``fd`` is a directory, whether it is open read-only, and its inode."""
    info = os.fstat(fd)
    read_only = (fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE) == os.O_RDONLY
    return stat.S_ISDIR(info.st_mode), read_only, (info.st_dev, info.st_ino)


@pytest.mark.parametrize(
    ("platform", "fullfsync_calls", "fsync_calls"),
    [("darwin", [(7, _FcntlRecorder.F_FULLFSYNC)], []), ("linux", [], [7])],
    ids=["darwin", "elsewhere"],
)
def test_flush_to_disk_uses_f_fullfsync_on_macos_and_fsync_elsewhere(
    monkeypatch: pytest.MonkeyPatch, platform: str, fullfsync_calls: list[tuple[int, int]], fsync_calls: list[int]
) -> None:
    recorder = _FcntlRecorder()
    synced = _fake_platform(monkeypatch, platform, recorder)
    file_sync.flush_to_disk(7)
    assert recorder.calls == fullfsync_calls
    assert synced == fsync_calls


def test_flush_to_disk_falls_back_to_fsync_on_a_volume_that_refuses_f_fullfsync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = _FcntlRecorder(OSError(errno.ENOTSUP, "injected"))
    synced = _fake_platform(monkeypatch, "darwin", recorder)
    file_sync.flush_to_disk(7)
    assert recorder.calls == [(7, _FcntlRecorder.F_FULLFSYNC)]
    assert synced == [7]


def test_sync_directory_flushes_the_directory_opened_read_only_and_closes_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    flushed: list[int] = []
    described: list[tuple[bool, bool, tuple[int, int]]] = []

    def recording_flush(fd: int) -> None:
        flushed.append(fd)
        described.append(_describe(fd))

    monkeypatch.setattr(file_sync, "flush_to_disk", recording_flush)
    closed = _record_closes(monkeypatch)
    file_sync.sync_directory(tmp_path)
    info = tmp_path.stat()
    assert described == [(True, True, (info.st_dev, info.st_ino))]
    assert closed.count(flushed[0]) == 1


def test_sync_directory_closes_the_directory_when_the_flush_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    flushed: list[int] = []

    def failing_flush(fd: int) -> None:
        flushed.append(fd)
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(file_sync, "flush_to_disk", failing_flush)
    closed = _record_closes(monkeypatch)
    with pytest.raises(OSError) as raised:
        file_sync.sync_directory(tmp_path)
    assert raised.value.errno == errno.EIO
    assert len(flushed) == 1
    assert closed.count(flushed[0]) == 1


@pytest.mark.parametrize(("removed", "flushes"), [("O_DIRECTORY", 0), ("O_CLOEXEC", 1)])
def test_sync_directory_looks_up_its_open_flags_on_each_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, removed: str, flushes: int
) -> None:
    """Without ``O_DIRECTORY`` a directory cannot be opened this way, so
    nothing is opened; without ``O_CLOEXEC`` the directory is still synced.
    Neither raises ``AttributeError``."""
    real_open = os.open
    opened: list[str] = []
    flushed: list[bool] = []

    def recording_open(path: object, flags: int, *args: object) -> int:
        opened.append(str(path))
        return real_open(path, flags, *args)

    monkeypatch.delattr(os, removed)
    monkeypatch.setattr(os, "open", recording_open)
    monkeypatch.setattr(file_sync, "flush_to_disk", lambda fd: flushed.append(_describe(fd)[0]))
    file_sync.sync_directory(tmp_path)
    assert opened == [str(tmp_path)] * flushes
    assert flushed == [True] * flushes


def test_the_sync_helpers_and_the_key_code_import_without_fcntl(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "-I", "-c", _IMPORT_WITHOUT_FCNTL, str(SRC)],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["fcntl_hidden"] is True
    outside = [path for path in report["files"] if not Path(path).resolve().is_relative_to(SRC.resolve())]
    assert outside == [], "the child imported another checkout's code"
