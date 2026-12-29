# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The README is a short front page that keeps its limits in view.

The README is the first page a developer reads on GitHub and the package
description on PyPI. The detail lives in ``docs/guide.md`` and
``docs/reproduce.md``, and their own tests move with it. This test guards
what stays on the front page: the definition sentence, the one-machine scope,
the limits a reader needs before relying on it, the runnable example at its
release tag, and the MCP registry marker. It also refuses wording that would
present unshipped work as shipped or widen the scope past one machine. One
labelled line may name a proposed service, after the limits and nowhere else.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from ccs.adapters.coherent_volume import CasCommitResult, CoherentVolume
from ccs.core.basis import BasisCommitAnswer

_README = Path(__file__).resolve().parents[1] / "README.md"

DEFINITION = (
    "agent-coherence is open-source concurrency control for AI agents that share "
    "files, plans and memory on the same machine."
)

MCP_NAME_MARKER = "`mcp-name: io.github.cohexa-ai/stale-write-guard-fs`"

# The scope line, exactly: availability, maturity, runtime, one host, licence.
SCOPE_LINE = "**Available today · Open-source alpha** · Python 3.11+ · One host · Apache-2.0"

# The release the example was checked against (v0.17.0, 2026-12-21). The
# website shows the same commands, byte for byte.
EXAMPLE_COMMANDS = (
    "git clone --depth 1 --branch v0.17.0 https://github.com/cohexa-ai/agent-coherence.git\n"
    "cd agent-coherence\n"
    "python3 -m venv .venv\n"
    ".venv/bin/python -m pip install .\n"
    ".venv/bin/python -m examples.basis_gate.stale_approval --runs 3\n"
)

# Each limit the front page must keep, as a phrase a reader sees.
REQUIRED_LIMITS = (
    pytest.param("One host", id="one-host-scope-line"),
    pytest.param("participating tools on one machine", id="participating-tools"),
    pytest.param("the inputs you track", id="inputs-you-track"),
    pytest.param("A local write cannot confirm an external outcome.", id="external-outcome"),
)

# Wording that claims more than one machine, a delivery guarantee, an SLA or a
# SOC 2 report, or announces unshipped work outside the one labelled line.
FORBIDDEN = (
    pytest.param(r"cross[- ]host", id="cross-host"),
    pytest.param(r"high[- ]availability", id="high-availability"),
    pytest.param(r"exactly[- ]once", id="exactly-once"),
    pytest.param(r"(?-i:\bSLA\b)", id="sla"),
    pytest.param(r"SOC ?2", id="soc2"),
    pytest.param(r"multi[- ]host", id="multi-host"),
    pytest.param(r"(?-i:\bHA\b)", id="ha"),
    pytest.param(r"across (?:systems|hosts|machines)", id="across-systems"),
    pytest.param(r"\bcoming (?:soon|next)\b", id="coming-soon"),
    pytest.param(r"\b(?:on|in) the roadmap\b", id="roadmap"),
)

# A doc link on the front page, relative or pinned to a release tag. The
# release PR pins links to blob/vX.Y.Z/, and that tag must be v0.17.1 or
# later, the first release with these sections.
_DOC_LINK = r"\]\((?:[^\s)]*/blob/v\d+\.\d+\.\d+/)?docs/guide\.md#{anchor}\)"

# The one line allowed to mention unshipped work, and how it must start.
PREVIEW_LABEL = "**Design preview · Proposed service, not released.**"
_PREVIEW_WORDS = re.compile(r"design preview|proposed service|\brefunds?\b|\bcredits?\b", re.IGNORECASE)
# Words that would turn the preview line into an offer or a shipped claim.
_PREVIEW_REFUSED = re.compile(
    r"\b(?:paid|enterprise|pric(?:e|es|ed|ing)|commercial|today|available now|shipping|released)\b",
    re.IGNORECASE,
)

_MAX_SOURCE_LINES = 80
_MAX_H2_SECTIONS = 2


def _readme() -> str:
    return _README.read_text(encoding="utf-8")


def _normalized(text: str) -> str:
    """Collapse whitespace, so a wrapped sentence still matches."""
    return " ".join(text.split())


def test_definition_sentence_is_on_the_front_page() -> None:
    assert DEFINITION in _normalized(_readme())


def test_scope_line_is_exact() -> None:
    assert SCOPE_LINE in _readme().splitlines(), "the README's scope line changed"


@pytest.mark.parametrize("phrase", REQUIRED_LIMITS)
def test_front_page_keeps_each_limit(phrase: str) -> None:
    assert phrase.lower() in _normalized(_readme()).lower(), f"the README dropped the limit {phrase!r}"


def test_example_commands_are_the_pinned_release_commands() -> None:
    blocks = re.findall(r"^```bash\n(.*?)^```", _readme(), re.MULTILINE | re.DOTALL)
    assert EXAMPLE_COMMANDS in blocks, "the README's shell example is not the pinned v0.17.0 commands"


def test_mcp_name_marker_is_present_and_last() -> None:
    lines = [line for line in _readme().splitlines() if line.strip()]
    assert MCP_NAME_MARKER in lines, "the MCP registry marker is missing or changed"
    assert lines[-1] == MCP_NAME_MARKER, "the MCP registry marker is not the last line"


@pytest.mark.parametrize("pattern", FORBIDDEN)
def test_front_page_refuses_wording(pattern: str) -> None:
    hits = re.findall(pattern, _readme(), re.IGNORECASE)
    assert not hits, f"the README says {hits[0]!r}"


def test_unshipped_work_is_one_labelled_line_after_the_limits() -> None:
    lines = _readme().splitlines()
    preview = [i for i, line in enumerate(lines) if _PREVIEW_WORDS.search(line)]
    assert len(preview) <= 1, f"unshipped work is mentioned on {len(preview)} lines, at most one is allowed"
    if not preview:
        return
    line = lines[preview[0]]
    assert line.startswith(PREVIEW_LABEL), "the preview line lost its label"
    prose = re.sub(r"\]\([^)]*\)", "]", line[len(PREVIEW_LABEL) :])
    sentences = re.findall(r"[.!?](?=\s|\)|$)", prose)
    assert len(sentences) == 1, "the preview line is more than one sentence after its label"
    refused = _PREVIEW_REFUSED.findall(prose)
    assert not refused, f"the preview line says {refused[0]!r}"
    limits_at = next((i for i, text in enumerate(lines) if "cannot confirm an external outcome" in text), None)
    assert limits_at is not None, "the README lost its external-outcome limit"
    assert preview[0] > limits_at, "the preview line sits above the limits"


def test_front_page_stays_short() -> None:
    text = _readme()
    assert len(text.splitlines()) <= _MAX_SOURCE_LINES
    assert len(re.findall(r"^## ", text, re.MULTILINE)) <= _MAX_H2_SECTIONS


def test_front_page_links_to_the_limits_and_guarantees() -> None:
    text = _readme()
    for anchor in ("limits-and-boundaries", "what-it-guarantees"):
        assert re.search(_DOC_LINK.format(anchor=anchor), text), f"the README lost its link to #{anchor}"


# --- The README's Python snippet runs as written -------------------------

_MANAGED = ("plans/**", "approvals/**")
_TARGET = "approvals/approvals.md"
_SEED = (
    ("plans/plan.md", b"plan: 500 beta emails\n"),
    ("plans/budget.md", b"cap: 500\n"),
    (_TARGET, b""),  # the README says to start with an empty target
)


def _record_approval() -> Callable[..., object]:
    """Load ``record_approval`` from the README's one python block."""
    blocks = re.findall(r"^```python\n(.*?)^```", _readme(), re.MULTILINE | re.DOTALL)
    assert len(blocks) == 1, "the README should carry exactly one python block"
    namespace: dict[str, object] = {}
    exec(compile(blocks[0], "README.md", "exec"), namespace)  # noqa: S102 - our own README
    return namespace["record_approval"]  # type: ignore[return-value]


@pytest.fixture
def volumes(tmp_path: Path) -> Iterator[tuple[CoherentVolume, CoherentVolume]]:
    for rel, body in _SEED:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(body)
    agent = CoherentVolume(tmp_path, managed=_MANAGED)
    peer = CoherentVolume(tmp_path, managed=_MANAGED)
    try:
        yield agent, peer
    finally:
        peer.close()
        agent.close()


def _approve(plan: bytes, cap: bytes) -> bytes:
    return b"approved\n"


def test_snippet_writes_when_inputs_are_unchanged(volumes, tmp_path: Path) -> None:
    agent, _ = volumes
    result = _record_approval()(agent, _approve)
    assert isinstance(result, CasCommitResult)
    assert (tmp_path / _TARGET).read_bytes() == b"approved\n"


def test_snippet_returns_none_when_review_declines(volumes, tmp_path: Path) -> None:
    agent, _ = volumes
    assert _record_approval()(agent, lambda plan, cap: None) is None
    assert (tmp_path / _TARGET).read_bytes() == b""


def _review_after(action: Callable[[], None]) -> Callable[[bytes, bytes], bytes]:
    """A review that lets a peer act between the reads and the commit."""

    def review(plan: bytes, cap: bytes) -> bytes:
        action()
        return b"approved\n"

    return review


def test_snippet_holds_when_a_peer_moves_the_inputs(volumes, tmp_path: Path) -> None:
    agent, peer = volumes

    def move_inputs() -> None:
        for rel, body in (("plans/plan.md", b"plan: all customers\n"), ("plans/budget.md", b"cap: 50000\n")):
            peer.write(rel, body)
            peer.release(rel)

    result = _record_approval()(agent, _review_after(move_inputs))
    assert isinstance(result, BasisCommitAnswer)
    assert result.recovery == "rederive"
    assert {member.path for member in result.moved} == {"plans/plan.md", "plans/budget.md"}
    assert (tmp_path / _TARGET).read_bytes() == b""


def test_snippet_holds_when_a_peer_writes_the_target(volumes, tmp_path: Path) -> None:
    agent, peer = volumes

    def write_target() -> None:
        data, version = peer.read_with_version(_TARGET)
        peer.write_cas_at(_TARGET, version, data + b"peer entry\n")

    result = _record_approval()(agent, _review_after(write_target))
    assert isinstance(result, BasisCommitAnswer)
    assert result.recovery == "rederive"
    assert (tmp_path / _TARGET).read_bytes() == b"peer entry\n"
