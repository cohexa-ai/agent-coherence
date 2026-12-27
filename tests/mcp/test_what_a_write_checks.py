"""Which ``swg_write`` calls the staleness check refuses, and which it admits.

The tool texts tell an agent which writes nothing refuses as stale, so that it
reads the file first. Each case here is one of those writes, against a real
coordinator: a peer's change is on disk, the write is admitted, and the change
is gone. They pin today's behaviour because the texts describe it; one that
starts to be refused makes a sentence of the texts false.

What these do not prove: one machine and loopback only, and the Python
coordinator only.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.lifecycle import LifecycleConfig
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.mcp.server import _do_reacquire, _do_read, _do_release, _do_write, _do_write_cas
from ccs.mcp.session import SessionConfig
from tests.coordinator_helpers import serve_in_process

_MANAGED = ("data/**",)
_PATH = "data/shared.txt"
_NEW = "data/new.txt"
_UNMANAGED = "notes.txt"
_BASE = "base\n"
_MINE = "base\nmine\n"
_PEER = "base\npeer\n"
_BOTH = "base\npeer\nmine\n"


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


@pytest.fixture
def server(tmp_path: Path) -> Iterator[CoordinatorHTTPServer]:
    """A strict coordinator for ``data/**`` running in this process."""
    (tmp_path / "data").mkdir()
    (tmp_path / _PATH).write_text(_BASE)
    (tmp_path / _UNMANAGED).write_text(_BASE)
    running = serve_in_process(tmp_path, "write-checks")
    yield running
    running.shutdown()


@pytest.fixture
def connect(tmp_path: Path, fast_cfg: LifecycleConfig, server: CoordinatorHTTPServer) -> Callable[[], CoherentVolume]:
    """Start one more server: each has its own volume, as each process does."""
    return lambda: CoherentVolume(tmp_path, managed=_MANAGED, on_error="strict", config=fast_cfg)


@pytest.fixture
def config(tmp_path: Path) -> SessionConfig:
    return SessionConfig(root=tmp_path.resolve(), managed=_MANAGED)


def _peer_commits(peer: CoherentVolume, config: SessionConfig, path: str = _PATH) -> None:
    """Another server's agent reads the file, writes it and lets it go."""
    _do_read(peer, config, path)
    assert _do_write(peer, config, path, _PEER).isError is False
    assert _do_release(peer, config, path).isError is False


def _read_nothing(mine: CoherentVolume, config: SessionConfig) -> None:
    """The agent read the file with its own file tools, or not at all."""


def _read_another_file(mine: CoherentVolume, config: SessionConfig) -> None:
    assert _do_read(mine, config, _UNMANAGED).isError is False


@pytest.mark.parametrize("before", [_read_nothing, _read_another_file])
def test_a_write_of_a_file_this_server_has_not_read_is_admitted_over_a_peers_change(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    before: Callable[[CoherentVolume, SessionConfig], None],
) -> None:
    mine = connect()
    before(mine, config)
    _peer_commits(connect(), config)

    written = _do_write(mine, config, _PATH, _MINE)

    assert written.isError is False
    assert (tmp_path / _PATH).read_text() == _MINE


def test_a_read_by_the_server_before_it_restarted_does_not_count(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The same agent, its server started again: the new process has not read
    the file, so the old read protects nothing."""
    assert _do_read(connect(), config, _PATH).structuredContent["content"] == _BASE
    _peer_commits(connect(), config)
    restarted = connect()

    assert _do_write(restarted, config, _PATH, _MINE).isError is False
    assert (tmp_path / _PATH).read_text() == _MINE


def test_a_read_that_found_no_file_does_not_count(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    mine, peer = connect(), connect()
    assert _do_read(mine, config, _NEW).structuredContent["reason"] == "file_not_found"
    assert _do_write(peer, config, _NEW, _PEER).isError is False
    assert _do_release(peer, config, _NEW).isError is False

    assert _do_write(mine, config, _NEW, _MINE).isError is False
    assert (tmp_path / _NEW).read_text() == _MINE


def test_a_write_of_a_file_deleted_since_the_read_brings_it_back(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    mine = connect()
    _do_read(mine, config, _PATH)
    (tmp_path / _PATH).unlink()

    assert _do_write(mine, config, _PATH, _MINE).isError is False
    assert (tmp_path / _PATH).read_text() == _MINE


def test_an_edit_of_an_unmanaged_file_is_not_seen_by_a_write_or_by_a_compare_and_swap(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The file reads at version 0, and a compare-and-swap at 0 always wins."""
    mine = connect()
    target = tmp_path / _UNMANAGED
    for write in (
        lambda version: _do_write(mine, config, _UNMANAGED, _MINE),
        lambda version: _do_write_cas(mine, config, {}, _UNMANAGED, version, _MINE),
    ):
        target.write_text(_BASE)
        version = _do_read(mine, config, _UNMANAGED).structuredContent["version"]
        target.write_text(_PEER)

        assert version == 0
        assert write(version).isError is False
        assert target.read_text() == _MINE


def _reacquire(shared: CoherentVolume, config: SessionConfig) -> str:
    return _do_reacquire(shared, config, _PATH).structuredContent["content"]


def _reacquire_and_write(shared: CoherentVolume, config: SessionConfig) -> str:
    content = _reacquire(shared, config) + "other caller\n"
    assert _do_write(shared, config, _PATH, content).isError is False
    return content


@pytest.mark.parametrize("other_caller", [_reacquire, _reacquire_and_write])
def test_another_caller_of_the_server_resets_the_check_and_a_compare_and_swap_still_refuses(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    other_caller: Callable[[CoherentVolume, SessionConfig], str],
) -> None:
    """Two callers share one server. The first read the file; a peer's change
    follows, and the second caller reacquires the file, or writes it. The
    first caller's older content is then admitted over the change, while the
    same content sent as a compare-and-swap at the first read's version is
    not."""
    shared = connect()
    first_read = _do_read(shared, config, _PATH).structuredContent["version"]
    _peer_commits(connect(), config)
    on_disk = other_caller(shared, config)

    refused = _do_write_cas(shared, config, {}, _PATH, first_read, _MINE)
    assert refused.structuredContent["reason"] == "version_mismatch"
    assert (tmp_path / _PATH).read_text() == on_disk

    assert _do_write(shared, config, _PATH, _MINE).isError is False
    assert (tmp_path / _PATH).read_text() == _MINE


def test_two_callers_that_both_read_first_lose_a_change_that_a_compare_and_swap_keeps(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """Each caller read right before its own write, and the first took longer
    to compose its content. The rule to read first narrows this gap and does
    not close it, so the description names the call that does."""
    shared = connect()
    first_read = _do_read(shared, config, _PATH).structuredContent["version"]
    assert _do_read(shared, config, _PATH).structuredContent["version"] == first_read
    assert _do_write(shared, config, _PATH, _PEER).isError is False

    refused = _do_write_cas(shared, config, {}, _PATH, first_read, _MINE)
    assert refused.structuredContent["reason"] == "version_mismatch"
    assert (tmp_path / _PATH).read_text() == _PEER

    assert _do_write(shared, config, _PATH, _MINE).isError is False
    assert (tmp_path / _PATH).read_text() == _MINE


@pytest.mark.parametrize("look", [_do_read, _do_reacquire])
def test_reading_right_before_the_write_keeps_both_changes(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig, look: Callable[..., object]
) -> None:
    """The rule the texts give, followed to the letter by an agent whose
    server never read the file."""
    mine = connect()
    _peer_commits(connect(), config)

    fresh = look(mine, config, _PATH).structuredContent["content"]
    assert _do_write(mine, config, _PATH, fresh + "mine\n").isError is False

    assert (tmp_path / _PATH).read_text() == _BOTH


def test_a_change_after_the_read_is_still_refused(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The contrast case: the check the texts promise is there."""
    mine = connect()
    _do_read(mine, config, _PATH)
    _peer_commits(connect(), config)

    refused = _do_write(mine, config, _PATH, _MINE)

    assert refused.structuredContent["reason"] == "stale_view"
    assert (tmp_path / _PATH).read_text() == _PEER
