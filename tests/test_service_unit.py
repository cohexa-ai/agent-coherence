# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator --print-unit``: the systemd unit it prints.

``systemd-analyze verify`` exits 0 for a misspelled setting and for a bad value,
and says so on stderr only, so the test that runs it reads what it printed, and
has a control that a bad unit fails."""

from __future__ import annotations

import os
import pwd
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from ccs.cli import _service_unit, coherence_coordinator
from ccs.cli._service_unit import UnitRefused, render_unit

_USER = "someone"


@pytest.fixture(autouse=True)
def an_installed_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """A user, and a Python environment in a place a unit can see, whatever
    this machine has."""
    account = pwd.struct_passwd((_USER, "x", 1234, 1234, "", "/nonexistent", "/bin/false"))
    known = {_USER: account, "root": account.__class__(("root", "x", 0, 0, "", "/root", "/bin/sh"))}
    monkeypatch.setattr(pwd, "getpwnam", known.__getitem__)
    monkeypatch.setattr(sys, "executable", "/opt/agents/bin/python")
    monkeypatch.setattr(_service_unit, "_where_python_runs_from", lambda _interpreter: (Path("/usr/lib/python3"),))
    monkeypatch.setattr(Path, "is_dir", lambda _path: True)


def _settings(unit: str) -> dict[str, list[str]]:
    settings: dict[str, list[str]] = {}
    for line in unit.splitlines():
        key, separator, value = line.partition("=")
        if separator and not line.startswith("#"):
            settings.setdefault(key, []).append(value)
    return settings


def test_the_unit_serves_the_workspace_as_the_user_with_this_python() -> None:
    settings = _settings(render_unit(Path("/srv/agents"), _USER))

    assert settings["ExecStart"] == [
        '"/opt/agents/bin/python" "-P" "-m" "ccs.cli.coherence_coordinator" "--serve" "--root" "/srv/agents"'
    ]
    assert settings["User"] == [_USER]
    assert settings["Type"] == ["notify"]
    assert settings["Workspace"] == ["/srv/agents"]


def test_the_unit_restarts_after_a_failure_but_not_after_a_refusal() -> None:
    settings = _settings(render_unit(Path("/srv/agents"), _USER))

    assert settings["Restart"] == ["on-failure"]
    assert settings["RestartPreventExitStatus"] == ["2"]
    assert settings["StartLimitIntervalSec"] == ["0"]


def test_the_unit_protects_the_system_and_leaves_the_state_directory_writable() -> None:
    settings = _settings(render_unit(Path("/srv/agents"), _USER))

    assert settings["NoNewPrivileges"] == ["yes"]
    assert settings["CapabilityBoundingSet"] == [""]
    assert settings["ProtectSystem"] == ["strict"]
    assert settings["ReadWritePaths"] == ['"/srv/agents/.coherence"']
    assert settings["ProtectHome"] == ["yes"]
    assert settings["PrivateTmp"] == ["yes"]
    assert settings["IPAddressDeny"] == ["any"]
    assert settings["IPAddressAllow"] == ["localhost"]
    assert "WorkingDirectory" not in settings


@pytest.mark.parametrize("home", ["/home/dev/agents", "/root/agents", "/run/user/1000/agents"])
def test_a_workspace_under_a_home_directory_keeps_home_readable(home: str) -> None:
    assert _settings(render_unit(Path(home), _USER))["ProtectHome"] == ["read-only"]


def test_a_python_under_a_home_directory_keeps_home_readable(monkeypatch: pytest.MonkeyPatch) -> None:
    """Hidden, the start would fail before any code of the coordinator runs."""
    monkeypatch.setattr(
        _service_unit, "_where_python_runs_from", lambda _interpreter: (Path("/home/dev/.local/share/python"),)
    )
    assert _settings(render_unit(Path("/srv/agents"), _USER))["ProtectHome"] == ["read-only"]


def test_a_path_with_characters_systemd_expands_is_escaped_per_setting() -> None:
    settings = _settings(render_unit(Path('/srv/a b%c$d"e\\f'), _USER))

    assert settings["ExecStart"][0].endswith('"--root" "/srv/a b%%c$$d\\"e\\\\f"')
    assert settings["ReadWritePaths"] == ['"/srv/a b%%c$d\\"e\\\\f/.coherence"']
    assert settings["RequiresMountsFor"] == ['"/srv/a b%%c$d\\"e\\\\f"']
    assert settings["Description"] == ['agent-coherence coordinator for /srv/a b%%c$d"e\\f']


@pytest.mark.parametrize(
    "root", ["/srv/a\nExecStartPre=/bin/x", "/srv/a\tb", "/srv/ends-in-a-space ", "/tmp/agents", "/var/tmp/agents"]
)
def test_a_workspace_the_unit_cannot_serve_is_refused(root: str) -> None:
    with pytest.raises(UnitRefused):
        render_unit(Path(root), _USER)


def test_a_python_in_a_temporary_directory_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "executable", "/tmp/venv/bin/python")

    with pytest.raises(UnitRefused, match="/tmp/venv/bin/python"):
        render_unit(Path("/srv/agents"), _USER)


@pytest.mark.parametrize(("user", "reason"), [("root", "does not need root"), ("nobody-here", "no user")])
def test_a_user_the_coordinator_must_not_run_as_is_refused(user: str, reason: str) -> None:
    with pytest.raises(UnitRefused, match=reason):
        render_unit(Path("/srv/agents"), user)


def test_the_command_prints_the_unit_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(_service_unit, "_PRIVATE_DIRS", ())

    assert coherence_coordinator.main(["--root", str(tmp_path), "--print-unit", _USER]) == 0

    assert capsys.readouterr().out == render_unit(tmp_path.resolve(), _USER)
    assert os.listdir(tmp_path) == []


def test_the_command_prints_a_refusal_on_stderr_and_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert coherence_coordinator.main(["--root", "/srv/agents", "--print-unit", "root"]) == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "does not need root" in captured.err


_ANALYZE = shutil.which("systemd-analyze")


@pytest.mark.skipif(_ANALYZE is None, reason="needs systemd-analyze, which the Linux CI image has")
class TestSystemdReadsTheUnit:
    @staticmethod
    def _verify(folder: Path, unit: str) -> subprocess.CompletedProcess[str]:
        path = folder / "agent-coherence-coordinator.service"
        path.write_text(unit, encoding="utf-8")
        # Without this option verify also reports faults of the host's own units.
        return subprocess.run(
            [str(_ANALYZE), "verify", "--recursive-errors=no", str(path)],
            capture_output=True, text=True, timeout=60, check=False,
        )

    @pytest.fixture
    def unit(self, monkeypatch: pytest.MonkeyPatch) -> str:
        # verify looks for the program, so name one that is there.
        monkeypatch.setattr(sys, "executable", "/usr/bin/env")
        return render_unit(Path('/srv/a b%c$d"e'), _USER)

    def test_verify_accepts_it_and_has_nothing_to_say(self, tmp_path: Path, unit: str) -> None:
        verified = self._verify(tmp_path, unit)

        assert (verified.returncode, verified.stdout, verified.stderr) == (0, "", "")

    @pytest.mark.parametrize(
        ("setting", "broken"),
        [("ProtectSystem=strict", "ProtectSytem=strict"), ("ProtectSystem=strict", "ProtectSystem=strictly")],
        ids=["misspelled", "bad_value"],
    )
    def test_verify_reports_a_broken_one(self, tmp_path: Path, unit: str, setting: str, broken: str) -> None:
        assert self._verify(tmp_path, re.sub(f"^{setting}$", broken, unit, flags=re.MULTILINE)).stderr != ""
