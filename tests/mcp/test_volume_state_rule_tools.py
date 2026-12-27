# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The MCP tools answer a path the volume refuses as an invalid path, never
by reading or writing through it.

The server checks a tool's path, then the volume resolves and opens it,
applying the same coordinator-state rule to the path it resolves and following
no link that resolve did not. The tool answers the volume's refusal
``invalid_path`` / ``fix_path``, not retryable, with a detail that names
neither the path nor the root.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from mcp.types import CallToolResult

import ccs.adapters.claude_code.workspace_files as workspace_files
import ccs.mcp.server as server_module
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.exceptions import WORKSPACE_LINK_KIND, WORKSPACE_STATE_FILE_LINK_KIND, WorkspacePathRefused
from ccs.mcp.server import (
    EffectBasisInput,
    EffectBeginCall,
    _do_effect_begin,
    _do_gate,
    _do_reacquire,
    _do_read,
    _do_release,
    _do_transfer,
    _do_write,
    _do_write_cas,
)
from ccs.mcp.session import SessionConfig

_PROBE = b"state bytes"
_DECOY = b"workspace bytes"
_PATH = "data/probe.txt"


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


def _config(root: Path) -> SessionConfig:
    return SessionConfig(root=root, managed=("data/**",))


def _swap(root: Path) -> None:
    os.rename(root / "data", root / "data.orig")
    os.symlink(".coherence", root / "data")


def _unswap(root: Path) -> None:
    link = root / "data"
    if link.is_symlink():
        link.unlink()
        os.rename(root / "data.orig", link)


def _swap_after(monkeypatch: pytest.MonkeyPatch, name: str, root: Path) -> None:
    """Swap ``data`` once, just after the server's first ``name`` check
    passed."""
    real = getattr(server_module, name)
    fired: list[bool] = []

    def check_then_swap(*args: object, **kwargs: object) -> object:
        out = real(*args, **kwargs)
        if not fired:
            fired.append(True)
            _swap(root)
        return out

    monkeypatch.setattr(server_module, name, check_then_swap)


def _state_unchanged(root: Path) -> bool:
    state = root / ".coherence"
    staged = [entry for entry in os.listdir(state) if entry.endswith(".tmp")]
    return (state / "probe.txt").read_bytes() == _PROBE and not staged


def _assert_invalid_path(result: CallToolResult, root: Path) -> None:
    body = result.structuredContent
    assert result.isError
    assert (body["reason"], body["recover"], body["retryable"]) == ("invalid_path", "fix_path", False)
    text = repr(result.content) + repr(body)
    assert _PROBE.decode() not in text
    assert _PATH not in body["detail"] and str(root) not in body["detail"]


_TOOLS: dict[str, Callable[[CoherentVolume, SessionConfig, dict], CallToolResult]] = {
    "swg_read": lambda v, c, _read: _do_read(v, c, _PATH),
    "swg_reacquire": lambda v, c, _read: _do_reacquire(v, c, _PATH),
    "swg_gate": lambda v, c, read: _do_gate(v, c, _PATH, read["version"], read["owner_generation"]),
    "swg_write": lambda v, c, _read: _do_write(v, c, _PATH, "new"),
    "swg_write_cas": lambda v, c, read: _do_write_cas(v, c, {}, _PATH, read["version"], "new"),
    "swg_release": lambda v, c, _read: _do_release(v, c, _PATH),
}


@pytest.mark.parametrize("tool", sorted(_TOOLS))
def test_a_directory_replaced_by_a_link_after_the_check_answers_invalid_path(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    config = _config(root)
    read = _do_read(vol, config, _PATH).structuredContent
    _swap_after(monkeypatch, "validate_uri", root)

    result = _TOOLS[tool](vol, config, read)

    _assert_invalid_path(result, root)
    assert _state_unchanged(root)


def test_a_transfer_whose_path_changed_after_the_check_answers_invalid_path(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _config(root)
    _do_write(vol, config, _PATH, "mine")
    _swap_after(monkeypatch, "validate_uri", root)

    result = _do_transfer(vol, config, [_PATH], "a" * 32)

    _assert_invalid_path(result, root)


def test_a_basis_member_that_changed_after_its_link_was_resolved_is_the_basis_refusal(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _config(root)
    read = _do_read(vol, config, _PATH).structuredContent
    _swap_after(monkeypatch, "resolve_link_key", root)
    basis = [EffectBasisInput(_PATH, read["version"], owner_generation=read["owner_generation"])]

    result = _do_effect_begin(vol, config, EffectBeginCall("k1", "abc", basis))

    body = result.structuredContent
    assert result.isError
    assert (body["reason"], body["input"]) == ("effect_input_invalid", "basis")
    assert vol.get_effect_record("k1") is None


def test_a_link_at_the_staging_name_is_never_written_through(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workspace_files.secrets, "token_hex", lambda _size: "fixed")
    os.symlink("../.coherence/probe.txt", root / "data" / "x.md.fixed.tmp")

    result = _do_write(vol, _config(root), "data/x.md", "new")

    assert (result.structuredContent["reason"], result.structuredContent["retryable"]) == ("io_error", False)
    assert _state_unchanged(root)
    assert (root / "data" / "x.md").read_bytes() == _DECOY


def _swap_before(monkeypatch: pytest.MonkeyPatch, volume: CoherentVolume, name: str, root: Path) -> None:
    """Swap ``data`` once, just before the volume's first ``name`` call: after
    the volume resolved the path, so only the walk can refuse it."""
    real = getattr(volume, name)
    fired: list[bool] = []

    def swap_then_call(*args: object, **kwargs: object) -> object:
        if not fired:
            fired.append(True)
            _swap(root)
        return real(*args, **kwargs)

    monkeypatch.setattr(volume, name, swap_then_call)


@pytest.mark.parametrize(
    "tool, step",
    [("swg_read", "_read_file_bytes"), ("swg_write", "_stage_tmp"), ("swg_write_cas", "_stage_tmp")],
)
def test_a_link_met_while_the_volume_opens_the_file_answers_invalid_path(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, tool: str, step: str
) -> None:
    config = _config(root)
    read = _do_read(vol, config, _PATH).structuredContent
    _swap_before(monkeypatch, vol, step, root)

    result = _TOOLS[tool](vol, config, read)

    _assert_invalid_path(result, root)
    assert result.structuredContent["detail"] == str(WorkspacePathRefused(WORKSPACE_LINK_KIND))
    assert _state_unchanged(root)


def test_a_read_whose_path_changed_before_its_handoff_was_looked_up_answers_invalid_path(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = vol.read_with_version_generation

    def read_then_swap(*args: object, **kwargs: object) -> object:
        out = real(*args, **kwargs)
        _swap(root)
        return out

    monkeypatch.setattr(vol, "read_with_version_generation", read_then_swap)

    result = _do_read(vol, _config(root), _PATH)

    _assert_invalid_path(result, root)
    assert _DECOY.decode() not in repr(result.content) + repr(result.structuredContent)


def test_a_write_to_a_path_that_resolves_to_the_root_answers_io_error(root: Path, vol: CoherentVolume) -> None:
    os.symlink("..", root / "data" / "up")

    result = _do_write(vol, _config(root), "data/up", "new")

    assert result.structuredContent["reason"] == "io_error"
    assert sorted(os.listdir(root)) == [".coherence", "data"]


# --- another name for a state file --------------------------------------------


def _link_state_file(root: Path) -> None:
    """Make the tools' path another name for the state file ``probe.txt``."""
    (root / _PATH).unlink()
    os.link(root / ".coherence" / "probe.txt", root / _PATH)


@pytest.mark.parametrize("tool", sorted(_TOOLS))
def test_another_name_for_a_state_file_answers_invalid_path(root: Path, vol: CoherentVolume, tool: str) -> None:
    config = _config(root)
    read = _do_read(vol, config, _PATH).structuredContent
    _link_state_file(root)

    result = _TOOLS[tool](vol, config, read)

    _assert_invalid_path(result, root)
    assert result.structuredContent["detail"] == str(WorkspacePathRefused(WORKSPACE_STATE_FILE_LINK_KIND))
    assert _state_unchanged(root)


def test_a_transfer_naming_another_name_for_a_state_file_answers_invalid_path(
    root: Path, vol: CoherentVolume
) -> None:
    config = _config(root)
    _do_write(vol, config, _PATH, "mine")
    _link_state_file(root)

    result = _do_transfer(vol, config, [_PATH], "a" * 32)

    _assert_invalid_path(result, root)
    assert _state_unchanged(root)


@pytest.mark.parametrize("tool", ["swg_read", "swg_write", "swg_write_cas"])
def test_another_name_made_after_the_check_is_the_volume_refusal(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    config = _config(root)
    read = _do_read(vol, config, _PATH).structuredContent
    real = server_module.validate_uri
    fired: list[bool] = []

    def check_then_link(*args: object, **kwargs: object) -> object:
        out = real(*args, **kwargs)
        if not fired:
            fired.append(True)
            _link_state_file(root)
        return out

    monkeypatch.setattr(server_module, "validate_uri", check_then_link)

    result = _TOOLS[tool](vol, config, read)

    _assert_invalid_path(result, root)
    assert result.structuredContent["detail"] == str(WorkspacePathRefused(WORKSPACE_STATE_FILE_LINK_KIND))
    assert _state_unchanged(root)
