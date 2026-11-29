# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The guide's effect-outcome record vocabulary is the one the code answers with.

A caller branches on the reason a refused begin or settle carries, and on the
reason of the two errors the effect verbs raise. ``EFFECT_REASONS`` is that
closed set, and the guide's "Effect-outcome record" section publishes it as one
table. This test parses the table and compares it with the set, so a reason
added on one side only fails here: a caller would otherwise branch on a word
nothing documents, or on one that never arrives.

The record lives in one store, so the guide must never tell a reader it works
across hosts or stays available when that store does not. The second test
fails on any such wording in the section, or anywhere else in the guide that
talks about the record.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from ccs.core.exceptions import EFFECT_REASONS

_GUIDE_PATH = Path(__file__).resolve().parents[1] / "docs" / "guide.md"

_SECTION_HEADING = "## Effect-outcome record"
_REASON_TABLE_HEADING = "### Refusals and what to do"

# Words that only a claim about more than one host or about availability would
# use. ``HA`` is matched case-sensitively, so the English "ha" never trips it.
_AVAILABILITY_WORDING = re.compile(
    r"cross[- ]?host|multi[- ]?host|across hosts|between hosts|high[- ]availability"
    r"|fail[- ]?over|replica|replicat",
    re.IGNORECASE,
)
_HA = re.compile(r"\bHA\b")

# What marks a paragraph elsewhere in the guide as one about the record.
_RECORD_CUES = ("effect_begin", "effect_settle", "get_effect_record", "effect-outcome record")


def _normalized(text: str) -> str:
    """Collapse every run of whitespace, so a wrapped sentence still matches."""
    return " ".join(text.split())


def _effect_section(guide: str) -> str:
    """The guide's effect-outcome record section, up to the next top-level heading."""
    assert f"\n{_SECTION_HEADING}\n" in guide, "the guide has no effect-outcome record section"
    return guide.split(f"\n{_SECTION_HEADING}\n", 1)[1].split("\n## ", 1)[0]


def _first_table(section: str, heading: str) -> list[dict[str, str]]:
    """The first table under ``heading`` in ``section``, one dict per body row
    keyed by the header cells with their backticks stripped.

    A subsection that loses its heading or its table yields an empty list,
    which fails the comparison below rather than passing vacuously.
    """
    assert f"\n{heading}\n" in section, f"the effect-outcome record section has no {heading!r}"
    body = section.split(f"\n{heading}\n", 1)[1].split("\n### ", 1)[0]
    header: list[str] | None = None
    rows: list[dict[str, str]] = []
    for line in body.splitlines():
        if not line.startswith("|"):
            if rows:
                break
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if header is None:
            header = [cell.strip("`") for cell in cells]
        elif not line.startswith("|---"):
            rows.append(dict(zip(header, cells)))
    return rows


def _token(cell: str) -> str:
    """A cell that holds one wire token in backticks, as the token."""
    assert cell.startswith("`") and cell.endswith("`"), f"not a single token: {cell!r}"
    return cell.strip("`")


def _units(text: str) -> list[str]:
    """``text`` cut into paragraphs, with each table row and each list item its
    own unit, so a match is reported with the claim it sits in."""
    return [unit for unit in re.split(r"\n\s*\n|\n(?=\|)|\n(?=\s*- )", text) if unit.strip()]


@pytest.fixture(scope="module")
def guide() -> str:
    return _GUIDE_PATH.read_text(encoding="utf-8")


def test_reason_table_is_exactly_the_closed_set(guide: str) -> None:
    """The reasons the guide's table lists are ``EFFECT_REASONS``, each once."""
    rows = _first_table(_effect_section(guide), _REASON_TABLE_HEADING)
    documented = [_token(row["reason"]) for row in rows]
    assert len(documented) == len(set(documented)), f"a reason is listed twice: {documented}"
    assert set(documented) == EFFECT_REASONS, (
        "the guide's effect reason table and EFFECT_REASONS have drifted; "
        f"documented-only={sorted(set(documented) - EFFECT_REASONS)}, "
        f"published-only={sorted(EFFECT_REASONS - set(documented))}"
    )


def test_no_cross_host_or_availability_wording_about_the_record(guide: str) -> None:
    """Neither the section nor any other guide paragraph about the record uses
    wording that would claim it spans hosts or survives its store."""
    section = _effect_section(guide)
    rest = guide.replace(section, "")
    about_the_record = [unit for unit in _units(rest) if any(cue in unit for cue in _RECORD_CUES)]
    offending = [
        _normalized(unit)[:160]
        for unit in _units(section) + about_the_record
        if _AVAILABILITY_WORDING.search(unit) or _HA.search(unit)
    ]
    assert not offending, f"the guide claims cross-host or availability behaviour for the record: {offending}"
