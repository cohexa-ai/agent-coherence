# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What ``examples/coordinator_service`` has to keep for its containers to work
together. The containers themselves are not started here."""

from __future__ import annotations

import importlib.util
import re
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

from ccs.adapters import CoherentVolume
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.cli.coherence_coordinator import build_parser
from ccs.core.basis import EffectBasisMember

_EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "coordinator_service"
_COMPOSE = yaml.safe_load((_EXAMPLE / "docker" / "docker-compose.yml").read_text(encoding="utf-8"))
_SERVICES: dict[str, dict[str, Any]] = _COMPOSE["services"]
_DOCKERFILE = (_EXAMPLE / "docker" / "Dockerfile").read_text(encoding="utf-8")


def test_the_coordinator_runs_as_a_service_of_the_shared_workspace() -> None:
    program, *arguments = _SERVICES["coordinator"]["command"]
    assert program == "agent-coherence-coordinator"
    parsed = build_parser().parse_args(arguments)
    assert parsed.serve and parsed.root == Path("/workspace")
    assert _SERVICES["coordinator"]["volumes"] == _SERVICES["executor"]["volumes"] == ["workspace:/workspace"]


def test_a_coordinator_that_was_asked_to_stop_stays_stopped() -> None:
    assert _SERVICES["coordinator"]["restart"] == "on-failure"


def test_the_shared_network_outlives_a_restart_of_the_coordinator() -> None:
    for name in ("coordinator", "executor"):
        assert _SERVICES[name]["network_mode"] == "service:net"
    assert _SERVICES["net"]["command"] == ["sleep", "infinity"]


def test_nothing_is_published_and_no_container_has_privileges() -> None:
    assert not [name for name, service in _SERVICES.items() if "ports" in service]
    assert _COMPOSE["networks"]["records"] == {"internal": True}
    for name in ("net", "coordinator", "executor"):
        service = _SERVICES[name]
        assert service["cap_drop"] == ["ALL"] and service["read_only"] is True
        assert service["security_opt"] == ["no-new-privileges:true"]
        assert service["user"] == "10001:10001"


def test_the_image_brings_the_policy_the_executor_asks_for() -> None:
    managed = re.search(r'managed=\("([^"]+)",\)', (_EXAMPLE / "executor.py").read_text(encoding="utf-8"))
    assert managed is not None
    (policy,) = re.findall(r"echo '(- .+)' \| tee (\S+) > (\S+)", _DOCKERFILE)
    assert yaml.safe_load(policy[0]) == [managed[1]]
    assert policy[1:] == ("/workspace/.coherence/tracked.yaml", "/workspace/.coherence/strict_mode.yaml")


def test_the_build_leaves_out_everything_it_does_not_copy() -> None:
    kept = (_EXAMPLE / "docker" / "Dockerfile.dockerignore").read_text(encoding="utf-8").splitlines()
    assert "*" in kept
    copied = {
        source.split("/")[0]
        for line in re.findall(r"^COPY (.+)$", _DOCKERFILE, re.MULTILINE)
        for source in line.split()[:-1]
    }
    assert copied == {line[1:].split("/")[0] for line in kept if line.startswith("!")}


@pytest.fixture
def executor(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> ModuleType:
    # Only its main() connects, and the driver is not installed everywhere.
    monkeypatch.setitem(sys.modules, "psycopg", ModuleType("psycopg"))
    monkeypatch.setenv("WORKSPACE", str(tmp_path))
    spec = importlib.util.spec_from_file_location("coordinator_service_executor", _EXAMPLE / "executor.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Records:
    """The executor's table, kept in a dict."""

    def __init__(self, rows: dict[str, int] | None = None) -> None:
        self.rows: dict[str, int] = dict(rows or {})
        self.inserts = 0
        self._found: tuple[str, int] | None = None

    def execute(self, statement: str, values: tuple[Any, ...]) -> _Records:
        if statement.startswith("INSERT"):
            self.inserts += 1
            self.rows.setdefault(*values)
        else:
            self._found = (values[0], self.rows[values[0]]) if values[0] in self.rows else None
        return self

    def fetchone(self) -> tuple[str, int] | None:
        return self._found


@contextmanager
def _attached(root: Path) -> Iterator[CoherentVolume]:
    """A volume on a coordinator of this test's own, stopped at its end."""
    config = LifecycleConfig(idle_shutdown_sec=0, sweep_interval_sec=0)
    try:
        with CoherentVolume(root, managed=("policy/**",), config=config) as volume:
            yield volume
    finally:
        stop_coordinator(root)


class _LosingRecords(_Records):
    """A table that takes no insert."""

    def execute(self, statement: str, values: tuple[Any, ...]) -> _Records:
        return self if statement.startswith("INSERT") else super().execute(statement, values)


@pytest.mark.parametrize(
    ("records", "shown"),
    [(_LosingRecords(), "None"), (_Records({"demo/refund-1": 75}), "('demo/refund-1', 75)")],
    ids=["no_row", "another_amount"],
)
def test_the_executor_settles_nothing_the_table_does_not_show(
    executor: ModuleType, tmp_path: Path, records: _Records, shown: str
) -> None:
    (tmp_path / "policy").mkdir()
    (tmp_path / "policy" / "refund-limit.txt").write_text("100\n", encoding="utf-8")
    with _attached(tmp_path) as volume:
        paid = executor.pay(volume, records, "demo/refund-1", 40)
        assert paid == f"not settled: for this key the table shows {shown}"
        assert executor.pay(volume, records, "demo/refund-1", 40) == "not paid now: effect_outcome_unknown"


def test_the_executor_writes_a_refund_once_and_none_over_the_limit(executor: ModuleType, tmp_path: Path) -> None:
    (tmp_path / "policy").mkdir()
    (tmp_path / "policy" / "refund-limit.txt").write_text("100\n", encoding="utf-8")
    records = _Records()
    with _attached(tmp_path) as volume:
        assert executor.pay(volume, records, "demo/refund-1", 40) == "paid 40"
        assert executor.pay(volume, records, "demo/refund-1", 40) == "not paid now: effect_already_confirmed"
        assert executor.pay(volume, records, "demo/refund-2", 120) == "over the limit of 100, not paid"
        _, read = volume.read_for_basis("policy/refund-limit.txt")
        volume.effect_begin(
            "demo/refund-3", payload_digest="0" * 64, basis_members=[EffectBasisMember(**read.to_wire())]
        )
        assert executor.pay(volume, records, "demo/refund-3", 60) == "not paid now: effect_outcome_unknown"
    assert (records.rows, records.inserts) == ({"demo/refund-1": 40}, 1)
