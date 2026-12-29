# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What each way of writing a file through a volume leaves of its mode."""

from __future__ import annotations

import os
import stat
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume

if TYPE_CHECKING:
    from ccs.mcp.session import SessionConfig

_TARGET = "data/a.txt"
_OTHER = "data/b.txt"


@pytest.fixture
def workspace(tmp_path: Path) -> Iterator[Path]:
    previous = os.umask(0o022)
    try:
        for rel in (_TARGET, _OTHER):
            (tmp_path / rel).parent.mkdir(exist_ok=True)
            (tmp_path / rel).write_bytes(b"old")
        yield tmp_path
    finally:
        os.umask(previous)
        stop_coordinator(tmp_path)


@pytest.fixture
def volume(workspace: Path) -> Iterator[CoherentVolume]:
    config = LifecycleConfig(
        idle_shutdown_sec=0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )
    with CoherentVolume(workspace, managed=("data/**",), config=config) as opened:
        yield opened


def _mode(path: Path) -> str:
    return oct(stat.S_IMODE(path.stat().st_mode))


def _write(volume: CoherentVolume) -> None:
    volume.read(_TARGET)
    volume.write(_TARGET, b"new")


def _write_cas(volume: CoherentVolume) -> None:
    volume.write_cas(_TARGET, lambda _old: b"new")


def _write_cas_at(volume: CoherentVolume) -> None:
    volume.write_cas_at(_TARGET, volume.read_with_version(_TARGET)[1], b"new")


def _publish_one(volume: CoherentVolume) -> None:
    volume.atomic_publish([(_TARGET, volume.read_with_version(_TARGET)[1], b"new")])


def _publish_two(volume: CoherentVolume) -> None:
    versions = {rel: volume.read_with_version(rel)[1] for rel in (_TARGET, _OTHER)}
    volume.atomic_publish([(rel, version, b"new") for rel, version in versions.items()])


def _commit_if_basis(volume: CoherentVolume) -> None:
    volume.write(_OTHER, b"basis")
    member = volume.read_for_basis(_OTHER)[1]
    volume.commit_if_basis([member], _TARGET, volume.read_with_version(_TARGET)[1], b"new")


def _mcp_config(volume: CoherentVolume) -> SessionConfig:
    pytest.importorskip("mcp.server.fastmcp", reason="the MCP server needs the mcp extra")
    from ccs.mcp.session import SessionConfig

    return SessionConfig(root=Path(volume.root), managed=("data/**",))


def _swg_write(volume: CoherentVolume) -> None:
    config = _mcp_config(volume)
    from ccs.mcp.server import _do_write

    volume.read(_TARGET)
    assert _do_write(volume, config, _TARGET, "new").isError is False


def _swg_write_cas(volume: CoherentVolume) -> None:
    config = _mcp_config(volume)
    from ccs.mcp.server import _do_write_cas

    version = volume.read_with_version(_TARGET)[1]
    assert _do_write_cas(volume, config, {}, _TARGET, version, "new").isError is False


_WRITES = [
    _write, _write_cas, _write_cas_at, _commit_if_basis, _publish_one, _publish_two, _swg_write, _swg_write_cas,
]


@pytest.mark.parametrize("mode", [0o755, 0o444, 0o600], ids=oct)
@pytest.mark.parametrize("write", _WRITES)
def test_a_write_keeps_the_files_mode(
    workspace: Path, volume: CoherentVolume, write: Callable[[CoherentVolume], None], mode: int
) -> None:
    target = workspace / _TARGET
    target.chmod(mode)

    write(volume)

    assert (target.read_bytes(), _mode(target)) == (b"new", oct(mode))


def test_each_published_file_keeps_its_own_mode(workspace: Path, volume: CoherentVolume) -> None:
    (workspace / _TARGET).chmod(0o600)
    (workspace / _OTHER).chmod(0o755)

    _publish_two(volume)

    assert (_mode(workspace / _TARGET), _mode(workspace / _OTHER)) == ("0o600", "0o755")


def test_a_file_a_write_creates_gets_the_usual_mode(workspace: Path, volume: CoherentVolume) -> None:
    volume.write("data/new.txt", b"new")

    assert _mode(workspace / "data/new.txt") == "0o644"
