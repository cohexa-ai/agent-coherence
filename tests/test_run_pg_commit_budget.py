# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The commit budget's bench, without a database: how it reads pgbench's logs
and what it answers. The figures themselves are measured by hand."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from contextlib import nullcontext
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from ccs.coordinator.postgres.registry import PostgresArtifactRegistry

REPO_ROOT = Path(__file__).resolve().parents[1]
TOOL = REPO_ROOT / "tools" / "run_pg_commit_budget.py"


def _load_tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("run_pg_commit_budget", TOOL)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


bench = _load_tool()


@pytest.mark.parametrize(
    ("share", "expected"), [(0.5, 50.0), (0.99, 99.0), (1.0, 100.0), (0.001, 1.0)]
)
def test_a_percentile_is_the_smallest_value_that_covers_its_share(share: float, expected: float) -> None:
    assert bench.percentile([float(value) for value in range(1, 101)], share) == expected


def test_a_cycle_is_timed_from_its_start_not_from_its_turn(tmp_path: Path) -> None:
    (tmp_path / "cycle.1").write_text("0 1 9000 0 1766000000 1 4000\n1 1 2500 0 1766000000 2 0\n")
    (tmp_path / "cycle.1.1").write_text("2 1 7000 0 1766000000 3\n")

    assert bench.cycle_times_ms(tmp_path) == [2.5, 5.0, 7.0]


@pytest.mark.parametrize(
    ("wins", "refusals", "agree"), [(7, 3, True), (7, 2, False), (8, 3, False)]
)
def test_counts_agree_only_when_the_store_saw_every_cycle_once(wins: int, refusals: int, agree: bool) -> None:
    cell = bench.Cell(bench.LOADS[0][0], None, 1, 10, wins, refusals, 1.0, 1.0, 1.0)

    assert cell.counts_agree is agree


@pytest.mark.parametrize("missing", ["the DSN", "pgbench", "psycopg"])
def test_without_a_server_or_pgbench_it_cannot_tell(
    missing: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("CCS_TEST_PG_DSN", "" if missing == "the DSN" else "postgresql://nowhere/none")
    monkeypatch.setattr(bench.shutil, "which", lambda _name: None if missing == "pgbench" else "/bin/pgbench")
    monkeypatch.setattr(bench.importlib.util, "find_spec", lambda _name: None if missing == "psycopg" else object())

    assert bench.main([]) == bench.CANNOT_TELL
    captured = capsys.readouterr()
    assert captured.out == "" and "postgresql://" not in captured.err


def test_the_password_is_not_on_the_command_line() -> None:
    shown, environment = bench.for_the_command_line({"host": "db", "user": "o'neil", "password": "s3cret"})

    assert shown == "host='db' user='o\\'neil'"
    assert environment["PGPASSWORD"] == "s3cret"


@pytest.mark.parametrize("name", ["sslpassword", "options"])
def test_a_setting_that_may_hold_a_secret_is_refused_by_name(name: str) -> None:
    """The key's passphrase has no environment variable to go in instead."""
    with pytest.raises(RuntimeError, match=name) as refused:
        bench.for_the_command_line({"host": "db", name: "s3cret"})

    assert "s3cret" not in str(refused.value)


class _Owner:
    """An owner connection that counts nothing and keeps what it was sent."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def __enter__(self) -> _Owner:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, statement: str, *_: object) -> _Owner:
        self.sent.append(statement)
        return self

    def fetchone(self) -> tuple[int]:
        return (0,)


def test_the_sessions_of_a_killed_pgbench_end_before_the_schema_goes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Their calls run on without it, and deadlocked with the drop."""
    owner = _Owner()
    driver = SimpleNamespace(
        connect=lambda _dsn, autocommit: owner,
        conninfo=SimpleNamespace(conninfo_to_dict=lambda _dsn: {"host": "h", "application_name": "mine"}),
    )
    monkeypatch.setitem(sys.modules, "psycopg", driver)
    with bench.bench("host=h") as store:
        assert f"application_name='{store.schema}'" in store.address

    ended, dropped = owner.sent[-2:]
    assert "pg_terminate_backend(pid, " in ended and "application_name = %s" in ended
    assert dropped == f"DROP SCHEMA IF EXISTS {store.schema} CASCADE"


_SETTINGS = {"host": "h", "password": "s3cret"}


def _store() -> object:
    return bench.Bench(_Owner(), "s", *bench.for_the_command_line(_SETTINGS))


@pytest.fixture
def runnable(monkeypatch: pytest.MonkeyPatch) -> None:
    """The tool finds all it needs, and its store counts nothing."""
    monkeypatch.setenv("CCS_TEST_PG_DSN", "postgresql://u:s3cret@h/db")
    monkeypatch.setattr(bench.shutil, "which", lambda _name: "/bin/pgbench")
    monkeypatch.setattr(bench.importlib.util, "find_spec", lambda _name: object())
    monkeypatch.setattr(bench, "bench", lambda _dsn: nullcontext(_store()))


@pytest.mark.usefixtures("runnable")
def test_a_run_that_breaks_stops_the_one_beside_it_and_shows_no_password(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The measured run dies while the 90 writers beside it go on."""
    argv = tmp_path / "argv"
    stand_in = tmp_path / "pgbench"
    stand_in.write_text(f'#!/bin/sh\necho "$@" >> {argv}\ncase "$*" in *"--client 90"*) exec sleep 60;; esac\nexit 3\n')
    stand_in.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(bench, "LOADS", bench.LOADS[-1:])
    started: list = []
    start = bench.Bench.start
    monkeypatch.setattr(bench.Bench, "start", lambda *given: started.append(start(*given)) or started[-1])

    assert bench.main(["1"]) == bench.CANNOT_TELL
    assert [run.poll() is not None for run in started] == [True, True]
    captured = capsys.readouterr()
    assert "pgbench ended with 3" in captured.err
    assert "s3cret" not in argv.read_text() + captured.out + captured.err


def _cell(wins: int) -> object:
    return bench.Cell(bench.LOADS[0][0], None, 1, 10, wins, 3, 1.0, 1.0, 1.0)


@pytest.mark.usefixtures("runnable")
@pytest.mark.parametrize(
    ("answers", "code", "reported"),
    [
        ([_cell(7), _cell(7)], bench.OK, 2),
        ([_cell(7), _cell(6)], bench.COUNTS_DISAGREE, 2),
        ([_cell(7), RuntimeError("pgbench ended with 3")], bench.CANNOT_TELL, 1),
        ([_cell(6), ValueError("no server at postgresql://u:s3cret@h/db")], bench.CANNOT_TELL, 1),
    ],
    ids=["every count agrees", "one does not", "a run broke", "a driver quoted the DSN"],
)
def test_it_reports_what_finished_and_answers_by_the_counts(
    answers: list, code: int, reported: int, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def next_answer(*_: object) -> object:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(bench, "LOADS", bench.LOADS[:2])
    monkeypatch.setattr(bench.Bench, "cell", next_answer)

    assert bench.main([]) == code
    captured = capsys.readouterr()
    assert len(json.loads(captured.out)["cells"]) == reported
    assert "s3cret" not in captured.out + captured.err


def test_every_figure_of_the_record_has_a_load() -> None:
    declared = PostgresArtifactRegistry.tier_record.throughput
    hot = [load for load, _ in bench.LOADS if load.artifact == bench.HOT]

    assert set(declared.offered_cycles_per_s) <= {load.rate for load in hot if load.writers == declared.writers}
    figured = {*declared.full_speed_writers, *(writers for writers, _ in declared.full_speed_wins_per_s)}
    assert figured <= {load.writers for load in hot if load.rate is None}


def test_no_workflow_runs_the_bench() -> None:
    workflows = (REPO_ROOT / ".github" / "workflows").glob("*.yml")

    assert not [path.name for path in workflows if "commit-budget" in (text := path.read_text()) or TOOL.stem in text]
