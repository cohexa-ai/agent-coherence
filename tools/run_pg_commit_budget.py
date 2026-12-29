# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Measure how often one artifact can be committed on the Postgres store.

Run by hand, never by CI: the figures depend on the machine, and nothing
passes or fails on speed. It provisions a schema of its own, drives the
store's ``commit_cas`` with ``pgbench`` and drops the schema again.

    CCS_TEST_PG_DSN=<owner DSN of a server you can throw away> python tools/run_pg_commit_budget.py

A full run takes about five minutes; a number after the command is the seconds
for each load, 20 without one. Exit codes: 0, the store's own counts agree with
every cycle pgbench ran; 1, they do not, so a commit was lost or counted twice;
2, it could not tell, for want of a server or because a run broke. ``make``
turns both 1 and 2 into 2.
"""

from __future__ import annotations

import importlib.util
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

CYCLE = Path(__file__).resolve().parents[1] / "benchmarks" / "postgres" / "commit_cycle.sql"
TENANT = "budget"
HOT, NEIGHBOUR = 1, 2
OK, COUNTS_DISAGREE, CANNOT_TELL = 0, 1, 2
_CONDITIONS = ("server_version", "fsync", "synchronous_commit", "synchronous_standby_names", "max_connections")


@dataclass(frozen=True)
class Load:
    """Writers on one artifact. ``rate`` is what all of them offer together
    per second; None means that each starts its next cycle at once."""

    artifact: int
    writers: int
    rate: int | None = None


@dataclass(frozen=True)
class Counts:
    """The cycles pgbench timed on one artifact and what the store counted."""

    cycles: int
    wins: int
    refusals: int

    @property
    def agree(self) -> bool:
        return self.cycles == self.wins + self.refusals


@dataclass(frozen=True)
class Cell:
    """What one load did, with the counts of the load beside it, if any."""

    load: Load
    beside: Load | None
    seconds: int
    counts: Counts
    beside_counts: Counts | None
    p50_ms: float
    p99_ms: float
    max_ms: float

    @property
    def counts_agree(self) -> bool:
        return all(counts.agree for counts in (self.counts, self.beside_counts) if counts)


LOADS: tuple[tuple[Load, Load | None], ...] = (
    *((Load(HOT, 10, rate), None) for rate in (10, 50, 100)),
    *((Load(HOT, writers), None) for writers in (1, 2, 4, 8, 10, 32, 90)),
    (Load(NEIGHBOUR, 2, 10), None),
    (Load(NEIGHBOUR, 2, 10), Load(HOT, 90)),
)


def percentile(sorted_values: list[float], share: float) -> float:
    """The smallest value that at least ``share`` of the values do not exceed."""
    return sorted_values[max(0, math.ceil(len(sorted_values) * share) - 1)]


def cycle_times_ms(logs: Path) -> list[float]:
    """Each cycle's time from its start, without the wait for its turn in an
    offered rate, which pgbench logs in a column of its own."""
    times = []
    for log in logs.iterdir():
        for line in log.read_text().splitlines():
            _client, _number, elapsed_us, _script, _epoch, _us, *lag_us = line.split()
            times.append((int(elapsed_us) - int(lag_us[0] if lag_us else 0)) / 1000)
    return sorted(times)


def server_in_the_environment(options: list[Any], name: str) -> dict[str, str]:
    """An environment that tells pgbench how to reach the server. The command
    line, which every user of the machine can read, says nothing of it. libpq
    has a variable for each setting that may be given, the password's too."""
    given = [option for option in options if option.val is not None]
    if refused := sorted(option.keyword.decode() for option in given if not option.envvar):
        raise RuntimeError(f"pgbench cannot be given these settings of the DSN: {', '.join(refused)}")
    return {**os.environ, **{option.envvar.decode(): option.val.decode() for option in given}, "PGAPPNAME": name}


@dataclass(frozen=True)
class Bench:
    """One provisioned schema and the pgbench runs on it."""

    owner: Any
    schema: str
    environment: dict[str, str]

    def start(self, load: Load, seconds: int, logs: Path) -> subprocess.Popen[str]:
        rate = [] if load.rate is None else ["--rate", str(load.rate)]
        return subprocess.Popen(
            ["pgbench", "--no-vacuum", "--log", f"--log-prefix={logs / 'cycle'}", "--file", str(CYCLE),
             "--client", str(load.writers), "--jobs", str(min(load.writers, 4)), "--time", str(seconds), *rate,
             "--define", f"schema={self.schema}", "--define", f"artifact={load.artifact}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=self.environment,
        )

    def run(self, loads: list[tuple[Load, int, Path]]) -> None:
        """Run the loads side by side to their end, or stop them all."""
        runs: list[subprocess.Popen[str]] = []
        try:
            for load in loads:
                runs.append(self.start(*load))
            for run in runs:
                output, _ = run.communicate()
                if run.returncode:
                    raise RuntimeError(f"pgbench ended with {run.returncode}: {output[-400:]}")
        finally:
            for run in runs:
                run.kill()
                run.wait()

    def counted(self, artifact: int) -> tuple[int, int]:
        """The commits the store took on the artifact, and those it refused."""
        (wins,) = self.owner.execute(
            f"SELECT version - 1 FROM {self.schema}.artifacts WHERE artifact_id = %s", (str(artifact),)
        ).fetchone()
        (refusals,) = self.owner.execute(
            f"SELECT coalesce(sum(count), 0) FROM {self.schema}.conflict_counters WHERE artifact_id = %s",
            (str(artifact),),
        ).fetchone()
        return int(wins), int(refusals)

    def cell(self, load: Load, beside: Load | None, seconds: int) -> Cell:
        loads = [load, beside] if beside else [load]
        before = [self.counted(each.artifact) for each in loads]
        with tempfile.TemporaryDirectory() as mine, tempfile.TemporaryDirectory() as others:
            logs = [Path(mine), Path(others)]
            self.run(list(zip(loads, (seconds, seconds + 4), logs)))
            times, beside_times = map(cycle_times_ms, logs)
        after = [self.counted(each.artifact) for each in loads]
        counts = [
            Counts(len(cycles), won - wins, refused - refusals)
            for cycles, (wins, refusals), (won, refused) in zip((times, beside_times), before, after)
        ]
        shares = (percentile(times, share) for share in (0.5, 0.99, 1.0))
        return Cell(load, beside, seconds, counts[0], counts[1] if beside else None, *shares)

    def conditions(self) -> dict[str, str]:
        """What the server says of itself. The DSN is never printed."""
        return {name: self.owner.execute(f"SHOW {name}").fetchone()[0] for name in _CONDITIONS}


@contextmanager
def bench(dsn: str) -> Iterator[Bench]:
    """A schema of its own on the server, dropped afterwards. Its name is said
    first, for a run that is killed before that."""
    import psycopg  # noqa: PLC0415 - checked for in main

    from ccs.coordinator.postgres.provisioning import render_provisioning_sql  # noqa: PLC0415

    schema = f"ccs_budget_{uuid4().hex[:8]}"
    environment = server_in_the_environment(psycopg.pq.Conninfo.parse(dsn.encode()), schema)
    with psycopg.connect(dsn, autocommit=True) as owner:
        if owner.info.server_version < 140000:
            raise RuntimeError("it needs PostgreSQL 14 or later")
        sys.stderr.write(f"schema {schema}, dropped at the end\n")
        try:
            owner.execute(render_provisioning_sql(schema, "CURRENT_USER"))
            for artifact in (HOT, NEIGHBOUR):
                owner.execute(
                    f"SELECT {schema}.register_artifact(%s, %s, %s, 1, 'h', NULL)",
                    (TENANT, str(artifact), f"{artifact}.md"),
                )
            yield Bench(owner, schema, environment)
        finally:
            _drop(owner, schema)


def _drop(owner: Any, schema: str) -> None:
    """The calls of a pgbench that was killed run on in the server, and one of
    them can deadlock with the drop, so its sessions end first."""
    try:
        owner.execute(
            "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity WHERE application_name = %s", (schema,)
        )
    finally:
        owner.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def _report(cells: list[Cell], conditions: dict[str, str]) -> None:
    rows = [{**asdict(cell), "counts_agree": cell.counts_agree,
             "cycles_per_s": round(cell.counts.cycles / cell.seconds, 1),
             "wins_per_s": round(cell.counts.wins / cell.seconds, 1)} for cell in cells]
    sys.stdout.write(json.dumps({"conditions": conditions, "cells": rows}, indent=2) + "\n")


def _measure(dsn: str, seconds: int, cells: list[Cell]) -> None:
    """Run every load, and report the finished ones even when a later one breaks."""
    with bench(dsn) as store:
        conditions = store.conditions()
        try:
            for load, beside in LOADS:
                cells.append(store.cell(load, beside, seconds))
        finally:
            _report(cells, conditions)


def main(argv: list[str]) -> int:
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn or shutil.which("pgbench") is None or importlib.util.find_spec("psycopg") is None:
        sys.stderr.write("cannot tell: it needs CCS_TEST_PG_DSN, psycopg, and pgbench on PATH\n")
        return CANNOT_TELL
    cells: list[Cell] = []
    code = OK
    try:
        _measure(dsn, int(argv[0]) if argv else 20, cells)
    except Exception as broken:  # noqa: BLE001 - whatever broke the run, it proves nothing about a commit
        # A driver's message can quote a DSN it could not read, password included.
        why = str(broken) if isinstance(broken, RuntimeError) else type(broken).__name__
        sys.stderr.write(f"cannot tell: {why}\n")
        code = CANNOT_TELL
    # What a finished load proved stands, whatever broke after it.
    return code if all(cell.counts_agree for cell in cells) else COUNTS_DISAGREE


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
