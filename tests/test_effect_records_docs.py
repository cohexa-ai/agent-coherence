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

The section's headline example is the code a reader copies, so the third test
runs it on a SQLite store and checks that the basis member it records carries
the registration its input was read under.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import EFFECT_REASONS
from ccs.core.hashing import compute_content_hash
from ccs.core.types import EFFECT_STATE_CONFIRMED, EffectRecord

_GUIDE_PATH = Path(__file__).resolve().parents[1] / "docs" / "guide.md"

_SECTION_HEADING = "## Effect-outcome record"
_REASON_TABLE_HEADING = "### Refusals and what to do"
_EXAMPLE_HEADING = "### Begin, settle and read"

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


def _rows_starting(guide: str, prefix: str) -> list[str]:
    return [line for line in guide.splitlines() if line.startswith(prefix)]


def test_the_guide_never_reads_a_missing_record_or_a_lost_answer_as_safe_to_fire(guide: str) -> None:
    """A record lost since its begin answers not-found for an effect that may
    have run, and an ``effect_outcome_unknown`` answer is the key's record,
    not the caller's attempt. Each guide row and paragraph that covers either
    says so, so a caller reading the guide alone never fires twice."""
    service_row, mcp_row = _rows_starting(guide, "| `effect_not_found` |")
    assert "durable: false" in service_row and "may already have happened" in service_row
    for words in ("durable: false", "may already have fired", "under a new key", "report the key"):
        assert words in mcp_row, words
    (lost_answer,) = _rows_starting(guide, "| `commit_unconfirmed` | `begin_again` |")
    assert "it never means the effect did not fire" in lost_answer
    assert "After a lost settle the effect already fired" in lost_answer
    section = _normalized(_effect_section(guide))
    assert "so it never means the effect did not fire. After a lost settle, read the key" in section
    assert "never means the effect did not run. After a lost settle, read the key with `get_effect_record`" in section


def _first_python_block(section: str, heading: str) -> str:
    """The first ```python block under ``heading`` in ``section``."""
    assert f"\n{heading}\n" in section, f"the effect-outcome record section has no {heading!r}"
    body = section.split(f"\n{heading}\n", 1)[1].split("\n### ", 1)[0]
    assert "```python\n" in body, f"{heading!r} has no python example"
    return body.split("```python\n", 1)[1].split("\n```", 1)[0]


def _subsection(section: str, heading: str) -> str:
    """The body under ``heading`` in ``section``, up to the next ``###`` heading."""
    assert f"\n{heading}\n" in section, f"the effect-outcome record section has no {heading!r}"
    return section.split(f"\n{heading}\n", 1)[1].split("\n### ", 1)[0]


_OWNER_HEADING = "### The owner must outlive the caller's process"


def test_the_owner_section_keeps_one_identity_to_one_process_at_a_time(guide: str) -> None:
    """Two processes running at once under one identity settle each other's
    keys, and the record cannot tell them apart. The owner section says so,
    says when a restart may take the identity back, and says what a second
    worker handed the same job does instead."""
    owner = _normalized(_subsection(_effect_section(guide), _OWNER_HEADING))
    for words in (
        "One identity that begins keys is used by one process at a time.",
        "only once the earlier process is known to have stopped",
        "never a silence, a missed heartbeat or a timeout",
        "each worker that runs while another does takes its own slot name",
        "The rule holds while a reconciler is named too.",
        "the second worker begins under its own identity and the same key",
        "from the effect and the retry's number",
        "never from the worker or at random",
        "To settle the keys of a worker known to have stopped",
        "(#settling-a-key-rejected)",
    ):
        assert words in owner, words


_MCP_EFFECT_TOOLS_LEAD = "**Effect tools: `swg_effect_begin` and `swg_effect_settle`.**"


def _paragraph_starting(guide: str, lead: str) -> str:
    """The one paragraph of the guide that starts with ``lead``, normalized."""
    (paragraph,) = [unit for unit in re.split(r"\n\s*\n", guide) if unit.startswith(lead)]
    return _normalized(paragraph)


def test_each_route_to_the_record_says_who_shares_one_owner(guide: str) -> None:
    """Over HTTP the owner is the session, in a volume it is the volume's
    session, and through the MCP server it is the server's. Each place says
    which callers that makes one owner, and what to run instead."""
    section = _normalized(_effect_section(guide))
    assert "Every process or subagent that posts as one `session_id` is one owner" in section
    assert "Every thread or task that calls one volume acts as that one owner" in section
    assert "Give each worker that may begin keys while another runs its own `CoherentVolume`" in section
    tools = _paragraph_starting(guide, _MCP_EFFECT_TOOLS_LEAD)
    assert "Every agent that calls one server's effect tools, a subagent included, shares that owner" in tools
    assert "run one server for each agent that begins keys while another does" in tools
    assert "(#settling-a-key-rejected)" in tools


def test_the_headline_example_names_one_worker_slot(guide: str) -> None:
    """The identity a reader copies from the example names one worker slot,
    run by one process at a time, never a role a pool of workers would share."""
    example = _first_python_block(_effect_section(guide), _EXAMPLE_HEADING)
    (name,) = re.findall(r'uuid\.uuid5\(uuid\.NAMESPACE_URL, "([^"]+)"\)', example)
    assert "slot" in name
    assert "one process at a time" in _normalized(example)


def test_the_headline_example_runs_and_records_each_input_with_its_registration(
    guide: str, tmp_path: Path
) -> None:
    """The example runs as written on the durable store, and the basis member
    it records carries the registration its input was read under: a member
    without one cannot see its input deleted and registered again at the same
    path and version, so the example a reader copies must not be that form."""
    example = _first_python_block(_effect_section(guide), _EXAMPLE_HEADING)
    charges: list[str] = []
    proofs: dict[str, str] = {}

    def charge(_payload: str, *, idempotency_key: str) -> SimpleNamespace:
        charges.append(idempotency_key)
        return SimpleNamespace(id="ch_0042", status="succeeded")

    with SqliteArtifactRegistry(tmp_path / "guide-example.db") as registry:
        service = CoordinatorService(registry)
        invoice = service.register_artifact(
            name="billing/invoice-0042.md", content="v1", content_hash=compute_content_hash("v1")
        )
        namespace: dict[str, object] = {
            "service": service,
            "invoice_id": invoice.id,
            "provider": SimpleNamespace(charge=charge),
            "store_proof": proofs.__setitem__,
        }
        exec(compile(example, "docs/guide.md effect example", "exec"), namespace)  # noqa: S102
        read = service.basis_member(invoice.id)

    record = namespace["record"]
    assert isinstance(record, EffectRecord)
    assert record.state == EFFECT_STATE_CONFIRMED
    assert charges == [record.key]
    (member,) = record.basis
    assert member.registration is not None
    assert (member.path, member.version, member.registration) == (
        read.member.path,
        read.member.version,
        read.member.registration,
    )
