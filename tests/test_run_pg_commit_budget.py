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
    whole, counts = bench.Counts(10, 7, 3), bench.Counts(10, wins, refusals)

    assert _cell(counts).counts_agree is agree
    assert _cell(whole, counts).counts_agree is agree, "the load beside it counts as well"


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


def _option(name: str, value: str | None, variable: str | None) -> SimpleNamespace:
    """One setting of a DSN, as libpq describes it."""
    encoded = [None if text is None else text.encode() for text in (name, value, variable)]
    return SimpleNamespace(keyword=encoded[0], val=encoded[1], envvar=encoded[2])


_DSN = [_option("host", "h", "PGHOST"), _option("password", "s3cret", "PGPASSWORD"), _option("port", None, "PGPORT")]


def test_pgbench_is_told_of_the_server_through_its_environment() -> None:
    told = bench.server_in_the_environment(_DSN, "ccs_budget_1")

    assert {name: told[name] for name in ("PGHOST", "PGPASSWORD", "PGAPPNAME")} == {
        "PGHOST": "h", "PGPASSWORD": "s3cret", "PGAPPNAME": "ccs_budget_1",
    }
    assert told.get("PGPORT") == os.environ.get("PGPORT")


def test_a_setting_with_no_variable_is_refused_by_name() -> None:
    """Only the command line is left for it, and every user can read that."""
    with pytest.raises(RuntimeError, match="sslpassword") as refused:
        bench.server_in_the_environment([*_DSN, _option("sslpassword", "s3cret", None)], "ccs_budget_1")

    assert "s3cret" not in str(refused.value)


class _Owner:
    """An owner connection that counts nothing and keeps what it was sent."""

    def __init__(self, server_version: int = 170000) -> None:
        self.info = SimpleNamespace(server_version=server_version)
        self.sent: list[tuple[str, object]] = []

    def __enter__(self) -> _Owner:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, statement: str, parameters: object = None) -> _Owner:
        self.sent.append((statement, parameters))
        if statement.startswith("SELECT pg_terminate_backend"):
            self.when_ending_sessions()
        return self

    def when_ending_sessions(self) -> None:
        return None

    def fetchone(self) -> tuple[int]:
        return (0,)


def _driver(monkeypatch: pytest.MonkeyPatch, owner: _Owner) -> None:
    parse = SimpleNamespace(parse=lambda _dsn: _DSN)
    driver = SimpleNamespace(connect=lambda _dsn, autocommit: owner, pq=SimpleNamespace(Conninfo=parse))
    monkeypatch.setitem(sys.modules, "psycopg", driver)


def test_the_sessions_of_a_killed_pgbench_end_before_the_schema_goes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Their calls run on without it, and deadlocked with the drop."""
    owner = _Owner()
    _driver(monkeypatch, owner)
    with bench.bench("host=h") as store:
        assert store.environment["PGAPPNAME"] == store.schema

    (ended, whose), (dropped, _) = owner.sent[-2:]
    assert "pg_terminate_backend(pid, " in ended and "application_name = %s" in ended
    assert whose == (store.schema,)
    assert dropped == f"DROP SCHEMA IF EXISTS {store.schema} CASCADE"


def test_the_schema_goes_even_when_its_sessions_cannot_be_ended(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A second Ctrl-C can arrive there. The schema's name was said before."""
    owner = _Owner()
    owner.when_ending_sessions = lambda: (_ for _ in ()).throw(KeyboardInterrupt)  # type: ignore[method-assign]
    _driver(monkeypatch, owner)
    with pytest.raises(KeyboardInterrupt), bench.bench("host=h") as store:
        assert store.schema in capsys.readouterr().err

    assert owner.sent[-1][0] == f"DROP SCHEMA IF EXISTS {store.schema} CASCADE"


def test_a_server_that_cannot_wait_for_a_session_to_end_is_refused_first(monkeypatch: pytest.MonkeyPatch) -> None:
    owner = _Owner(server_version=130012)
    _driver(monkeypatch, owner)

    with pytest.raises(RuntimeError, match="PostgreSQL 14"), bench.bench("host=h"):
        pass
    assert owner.sent == []


def _store() -> object:
    return bench.Bench(_Owner(), "s", bench.server_in_the_environment(_DSN, "s"))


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

    assert bench.main(["3"]) == bench.CANNOT_TELL
    assert [run.poll() is not None for run in started] == [True, True]
    measured = next(line for line in argv.read_text().splitlines() if "--client 2 " in line)
    assert "--time 3 " in measured and "--rate 10 " in measured
    captured = capsys.readouterr()
    assert "pgbench ended with 3" in captured.err
    assert "s3cret" not in argv.read_text() + captured.out + captured.err


def _cell(counts: object, beside_counts: object | None = None) -> object:
    return bench.Cell(bench.LOADS[0][0], None, 1, counts, beside_counts, 1.0, 1.0, 1.0)


def _won(wins: int) -> object:
    return _cell(bench.Counts(10, wins, 3))


@pytest.mark.usefixtures("runnable")
@pytest.mark.parametrize(
    ("answers", "code", "reported"),
    [
        ([_won(7), _won(7)], bench.OK, [True, True]),
        ([_won(7), _won(6)], bench.COUNTS_DISAGREE, [True, False]),
        ([_won(7), RuntimeError("pgbench ended with 3")], bench.CANNOT_TELL, [True]),
        ([_won(7), ValueError("no server at postgresql://u:s3cret@h/db")], bench.CANNOT_TELL, [True]),
        ([_won(6), RuntimeError("pgbench ended with 3")], bench.COUNTS_DISAGREE, [False]),
    ],
    ids=["every count agrees", "one does not", "a run broke", "a driver quoted the DSN", "one did not before a break"],
)
def test_it_reports_what_finished_and_answers_by_the_counts(
    answers: list, code: int, reported: list[bool], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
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
    assert [cell["counts_agree"] for cell in json.loads(captured.out)["cells"]] == reported
    assert "s3cret" not in captured.out + captured.err


def test_every_figure_of_the_record_has_a_load() -> None:
    declared = PostgresArtifactRegistry.tier_record.throughput
    hot = [load for load, _ in bench.LOADS if load.artifact == bench.HOT]

    assert set(declared.offered_cycles_per_s) <= {load.rate for load in hot if load.writers == declared.writers}
    figured = {*declared.full_speed_writers, *(writers for writers, _ in declared.full_speed_wins_per_s)}
    assert figured <= {load.writers for load in hot if load.rate is None}
    beside = [other for load, other in bench.LOADS if load.artifact == bench.NEIGHBOUR]
    assert [other and (other.artifact, other.rate) for other in beside] == [None, (bench.HOT, None)]
    assert len(declared.neighbour_p99_ms) == len(beside)


def test_no_workflow_runs_the_bench() -> None:
    workflows = (REPO_ROOT / ".github" / "workflows").glob("*.yml")

    assert not [path.name for path in workflows if "commit-budget" in (text := path.read_text()) or TOOL.stem in text]
