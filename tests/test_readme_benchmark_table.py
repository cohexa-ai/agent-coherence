# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The published benchmark table matches the result files it reports.

The real-workload table lives in ``docs/reproduce.md`` (the README links to
it). Each row of that table names a LangGraph benchmark whose
run is committed under ``benchmarks/results/langgraph_real/``. The Agents,
Reads:Writes, Hit rate and Savings cells must equal what that file records, so
a cell edited by hand, or a re-run that never reached the table, fails here.
``tools/check_readme_numbers.py`` checks the Savings column against
``benchmarks/expected.json``; this test reads the result files instead.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]
_TABLE_DOC = _REPO_ROOT / "docs" / "reproduce.md"
_RESULTS_DIR = _REPO_ROOT / "benchmarks" / "results" / "langgraph_real"
_TABLE_HEADER = "| Workload | Agents | Reads:Writes | Hit rate | Savings |"

# Each table row and the result file its numbers come from.
_RESULT_FILE_BY_ROW = {
    "Planning (read-heavy)": "4-agent_planning_pipeline_(read-heavy).json",
    "Code review (moderate)": "3-agent_code_review_(write-moderate).json",
    "High-churn (write-heavy)": "4-agent_high-churn_(write-heavy).json",
}


def _cells(line: str) -> list[str]:
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def _readme_table() -> dict[str, dict[str, str]]:
    """The benchmark table, one dict per row keyed by column name."""
    doc = _TABLE_DOC.read_text(encoding="utf-8")
    assert doc.count(_TABLE_HEADER) == 1, "docs/reproduce.md has no single benchmark table"
    # The first line is the rest of the header line, the second the separator.
    body = doc.split(_TABLE_HEADER, 1)[1].splitlines()[2:]
    rows: dict[str, dict[str, str]] = {}
    for line in body:
        if not line.startswith("|"):
            break
        row = dict(zip(_cells(_TABLE_HEADER), _cells(line), strict=True))
        rows[row["Workload"]] = row
    return rows


def _result(row_name: str) -> dict:
    return json.loads((_RESULTS_DIR / _RESULT_FILE_BY_ROW[row_name]).read_text(encoding="utf-8"))


def test_readme_benchmark_table_has_one_row_per_result_file():
    assert set(_readme_table()) == set(_RESULT_FILE_BY_ROW)
    assert {path.name for path in _RESULTS_DIR.glob("*.json")} == set(_RESULT_FILE_BY_ROW.values())


@pytest.mark.parametrize("row_name", sorted(_RESULT_FILE_BY_ROW))
def test_readme_reads_writes_cell_equals_result_file_counts(row_name):
    row = _readme_table()[row_name]
    result = _result(row_name)

    assert row["Reads:Writes"] == f"{result['num_reads']}:{result['num_writes']}"


@pytest.mark.parametrize("row_name", sorted(_RESULT_FILE_BY_ROW))
def test_readme_agents_hit_rate_and_savings_equal_result_file(row_name):
    row = _readme_table()[row_name]
    result = _result(row_name)

    assert row["Agents"] == result["label"].split("-agent", 1)[0]
    assert row["Hit rate"] == f"{round(result['cache_hit_rate'] * 100)}%"
    assert row["Savings"] == f"**{round(result['token_reduction_pct'])}%**"
