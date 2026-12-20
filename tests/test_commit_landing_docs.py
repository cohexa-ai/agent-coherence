# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The docs state the commit-landing refusal the code gives (#670).

A plain write made while another session's compare-and-swap commit of the
file is still reaching disk is refused for at most a bound, and the docs tell
a caller how long to wait before a plain write heals a commit that never
landed. A reader acts on that number, so every place the README, the guide
and the newest CHANGELOG section that names the refusal state it is checked against
``COMMIT_LANDING_TTL_SEC``: a bound changed in the code fails here until the
docs say the new one. The guide's section must also name the wire vocabulary a
client branches on, and the split-pair retry texts must give the bound, not
the "few seconds" they gave before the guard.

Every search runs over whitespace-normalized text, because the guide wraps
its prose.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from ccs.core.commit_landing import COMMIT_LANDING_TTL_SEC
from ccs.core.exceptions import COMMIT_LANDING_REASON

_REPO_ROOT = Path(__file__).resolve().parents[1]
_README = _REPO_ROOT / "README.md"
_GUIDE = _REPO_ROOT / "docs" / "guide.md"
_CHANGELOG = _REPO_ROOT / "CHANGELOG.md"

_SECTION_HEADING = "### Mixing plain and compare-and-swap writers"

# A number of seconds as the docs write one: "60 seconds", "60-second", "60 s".
_SECONDS = re.compile(r"\b(\d+(?:\.\d+)?)(?:[ -]seconds?\b| s\b)")


def _normalized(text: str) -> str:
    """Collapse every run of whitespace, so a wrapped sentence still matches."""
    return " ".join(text.split())


def _units(text: str) -> list[str]:
    """``text`` cut into paragraphs, with each table row and each top-level
    list item its own unit, so a number is judged by the claim it sits in."""
    return [unit for unit in re.split(r"\n\s*\n|\n(?=\|)|\n(?=- )", text) if unit.strip()]


def _mentions_the_refusal(unit: str) -> bool:
    return "CommitLanding" in unit or COMMIT_LANDING_REASON in unit


def _section(guide: str) -> str:
    assert f"\n{_SECTION_HEADING}\n" in guide, f"the guide has no {_SECTION_HEADING!r} section"
    return guide.split(f"\n{_SECTION_HEADING}\n", 1)[1].split("\n### ", 1)[0].split("\n## ", 1)[0]


def _table_row(text: str, first_cell: str) -> str:
    rows = [line for line in text.splitlines() if line.startswith(f"| {first_cell} |")]
    assert len(rows) == 1, f"expected one table row for {first_cell}, found {len(rows)}"
    return rows[0]


@pytest.fixture(scope="module")
def guide() -> str:
    return _GUIDE.read_text(encoding="utf-8")


def _readme_units() -> list[str]:
    return [unit for unit in _units(_README.read_text(encoding="utf-8")) if _mentions_the_refusal(unit)]


def _guide_units() -> list[str]:
    """Every unit of the guide's section, which is all about the refusal, and
    each unit elsewhere in the guide that names it."""
    guide = _GUIDE.read_text(encoding="utf-8")
    section = _section(guide)
    rest = guide.replace(section, "")
    return _units(section) + [unit for unit in _units(rest) if _mentions_the_refusal(unit)]


def _changelog_units() -> list[str]:
    """The units that name the refusal in the newest CHANGELOG section that
    has any: [Unreleased] while it carries them, otherwise the release that
    shipped them. Older sections stay as released and are not checked."""
    sections = _CHANGELOG.read_text(encoding="utf-8").split("\n## [")[1:]
    for section in sections:
        units = [unit for unit in _units(section) if _mentions_the_refusal(unit)]
        if units:
            return units
    return []


@pytest.mark.parametrize(
    "units",
    [
        pytest.param(_readme_units, id="README"),
        pytest.param(_guide_units, id="guide"),
        pytest.param(_changelog_units, id="CHANGELOG-newest"),
    ],
)
def test_every_stated_bound_is_the_code_bound(units) -> None:
    """Each paragraph, table row or list item about the refusal that states a
    number of seconds states the code's bound, and the doc states it at least
    once, so the check is never vacuous."""
    bound = f"{COMMIT_LANDING_TTL_SEC:g}"
    stated = [
        (number, _normalized(unit)[:120])
        for unit in units()
        for number in _SECONDS.findall(unit)
    ]
    assert stated, "no paragraph naming the commit-landing refusal states its bound in seconds"
    wrong = [(number, where) for number, where in stated if f"{float(number):g}" != bound]
    assert not wrong, f"these state a bound other than COMMIT_LANDING_TTL_SEC={bound}: {wrong}"


def test_the_guide_section_names_the_wire_vocabulary(guide: str) -> None:
    """The section a client reads before branching names the reason token,
    the exception, the refusal's fields, the opt-in key, the /status keys and
    the three-state capability, each as the code spells it."""
    section = _normalized(_section(guide))
    for token in (
        f"`{COMMIT_LANDING_REASON}`",
        "`CommitLanding`",
        "`committed_version`",
        "`expires_in_sec`",
        '`"on_commit_landing": "refuse"`',
        "`pre_edit_commit_landing`",
        "`pre_edit_commit_landing_refusals_total`",
        "`commit_landing_expired_admits_total`",
        "`guards_commit_landing`",
        "`COMMIT_LANDING_TTL_SEC`",
    ):
        assert token in section, f"the guide's {_SECTION_HEADING!r} section does not name {token}"


def test_the_guide_section_states_the_recovery(guide: str) -> None:
    """The one recovery rule: re-read and compare-and-swap within the bound,
    a plain write past it, and the committer's own branch, which writes at
    once only over a refused read or the bytes its change was based on, and
    only on a coordinator that guards commit landing; a peer's commit still
    landing refuses that write too."""
    section = _normalized(_section(guide))
    for claim, phrase in (
        ("within the bound, re-read then compare-and-swap", "`write_cas_at()` at the version that read returns"),
        ("past the bound, a plain write heals", "the commit never reached disk, and a plain `write()`"),
        (
            "the committer's branch, on a guarding coordinator only",
            "If the read is refused, or returns exactly the bytes your change was based on, and "
            "`guards_commit_landing` is `True`, write your bytes now with a plain `write()` from the "
            "same volume",
        ),
        (
            "a peer's commit still landing refuses the committer's write",
            "If that `write()` raises `CommitLanding`, another session's commit is the one still landing",
        ),
        (
            "without the guard, the committer waits first",
            "If `guards_commit_landing` is not `True`, wait about a second between reads, for up to "
            "about a minute, before you write",
        ),
        ("any other bytes are a peer's commit", "someone else committed: merge your change into them"),
    ):
        assert _normalized(phrase) in section, f"the guide no longer states: {claim}"


def test_the_split_pair_retry_texts_give_the_bound(guide: str) -> None:
    """The ``swg_read`` rows and the effect fence's ``split_pair`` hold row
    say to retry for up to about a minute, the bound in words, not for a few
    seconds, which a peer's commit can outlast while plain writes stay
    refused."""
    assert COMMIT_LANDING_TTL_SEC == 60.0, "the bound moved: reword 'about a minute' in the docs"
    readme = _README.read_text(encoding="utf-8")
    for where, row in (
        ("README swg_read", _table_row(readme, "`swg_read`")),
        ("guide swg_read", _table_row(guide, "`swg_read`")),
        ("guide split_pair hold", _table_row(guide, "`split_pair`")),
    ):
        assert "about a minute" in row and "few seconds" not in row, f"{where}: {row}"


def test_the_swg_write_table_lists_the_refusal(guide: str) -> None:
    """``swg_write``'s answers table has a ``commit_landing`` row, so an
    agent host that matches reasons finds it."""
    _table_row(guide, f"`{COMMIT_LANDING_REASON}`")
