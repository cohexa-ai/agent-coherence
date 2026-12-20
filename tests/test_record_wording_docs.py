# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The front-page docs do not call the library a record or a ledger.

`CoherentVolume` and the MCP tools check a write to a managed path against the
version its writer last read. This package's coordinator keeps current state
and a count of refusals, and by default no history of each commit, so a
sentence that calls the library "the verified record" or "a ledger" promises a
history nothing stores (#616).

The two-records framing stays: what the infrastructure can verify, against
what the model narrates. It describes what can be checked, not what the
library keeps, so only the two phrases are refused here.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]
_DOCS = ("README.md", "docs/guide.md", "docs/why-coherence-matters.md")

# \s+ so a phrase wrapped across two lines is still found.
_RECORD_WORDING = re.compile(r"\bverified\s+record|\bledger", re.IGNORECASE)


def _hits(text: str) -> list[str]:
    """Each match as ``line N: phrase``, with the line it starts on."""
    return [
        f"line {text.count(chr(10), 0, match.start()) + 1}: {' '.join(match.group().split())}"
        for match in _RECORD_WORDING.finditer(text)
    ]


@pytest.mark.parametrize("doc", _DOCS)
def test_front_page_doc_has_no_verified_record_or_ledger(doc: str) -> None:
    text = (_REPO_ROOT / doc).read_text(encoding="utf-8")

    hits = _hits(text)

    assert not hits, (
        f"{doc} uses a phrase banned by #616: {hits}. Say what is checked at a "
        "write and what is kept as current state, not that the library is a record."
    )


@pytest.mark.parametrize(
    "sentence",
    [
        "This is the verified record for shared state.",
        "keeping the verified\nrecord authoritative",
        "a different Ledger, and it belongs to your outbox",
    ],
)
def test_record_wording_check_with_each_spelling_finds_it(sentence: str) -> None:
    assert _hits(sentence), f"the check missed {sentence!r}"
