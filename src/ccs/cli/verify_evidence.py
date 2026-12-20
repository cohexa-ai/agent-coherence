# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-verify-evidence`` — verify an evidence export offline.

Usage::

    agent-coherence-verify-evidence EXPORT [--keys KEYS] [--anchors ANCHORS] [--json]

``EXPORT`` is the evidence export. ``KEYS`` holds the key fingerprints the
auditor received apart from the export, and ``ANCHORS`` the checkpoints the
auditor fetched from the anchor, with their retention.
``docs/usage/evidence-format.md`` describes all three files. The command
reads those files and nothing else, opens no network connection, and writes
only its report, to stdout (``--json`` for one JSON object).

Exit codes:

- ``0`` pass: every check passed.
- ``1`` fail: at least one check failed.
- ``2`` usage error (from argparse).
- ``3`` cannot tell: no check failed and at least one could not tell.
- ``4`` an input could not be read: missing or unreadable, not JSON in the
  format's subset, malformed, or of a format version this verifier does not
  read. The reason goes to stderr.
- ``5`` the signature library is missing: install ``agent-coherence[evidence]``.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, TypeVar

from ccs.replay.evidence import (
    CANNOT_TELL,
    FAIL,
    PASS,
    EvidenceCryptoUnavailable,
    EvidenceFormatError,
    EvidenceReport,
    load_json_file,
    parse_anchors,
    parse_export,
    parse_fingerprints,
    verify_evidence,
)

EXIT_CODES = {PASS: 0, FAIL: 1, CANNOT_TELL: 3}
EXIT_UNREADABLE = 4
EXIT_NO_SIGNATURE_LIBRARY = 5
_LABELS = {PASS: "pass", FAIL: "FAIL", CANNOT_TELL: "CANNOT TELL"}
_PROG = "agent-coherence-verify-evidence"
_Parsed = TypeVar("_Parsed")


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        report = verify_evidence(
            _read(args.export, parse_export),
            fingerprints=_read(args.keys, parse_fingerprints) if args.keys else None,
            anchors=_read(args.anchors, parse_anchors) if args.anchors else None,
        )
    except EvidenceFormatError as exc:
        print(f"{_PROG}: {_printable(str(exc))}", file=sys.stderr)
        return EXIT_UNREADABLE
    except EvidenceCryptoUnavailable as exc:
        print(f"{_PROG}: {_printable(str(exc))}", file=sys.stderr)
        return EXIT_NO_SIGNATURE_LIBRARY
    print(json.dumps(report.to_dict(), indent=2) if args.json else _human(report))
    return EXIT_CODES[report.verdict]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog=_PROG, description="Verify an evidence export offline.")
    parser.add_argument("export", type=Path, help="the evidence export (JSON)")
    parser.add_argument("--keys", type=Path, help="key fingerprints received apart from the export")
    parser.add_argument("--anchors", type=Path, help="anchored checkpoints fetched from the anchor")
    parser.add_argument("--json", action="store_true", help="print the report as one JSON object")
    return parser


def _read(path: Path, parse: Callable[[Any], _Parsed]) -> _Parsed:
    try:
        return parse(load_json_file(path))
    except EvidenceFormatError as exc:
        message = str(exc)
        raise EvidenceFormatError(message if message.startswith(str(path)) else f"{path}: {message}") from exc


def _printable(text: str) -> str:
    """Escape control and format characters an input file could use to rewrite the terminal."""
    return "".join(ch if ch.isprintable() else repr(ch)[1:-1] for ch in text)


def _human(report: EvidenceReport) -> str:
    lines = [f"Evidence export: {report.kind}, log {report.log_id!r}, tree size {report.tree_size}, "
             f"format version {report.format_version}"]
    for check in report.checks:
        lines.append(f"{check.name}: {_LABELS[check.verdict]}")
        lines.extend(f"  {_LABELS[finding.verdict]}: {finding.message}" for finding in check.findings)
    if report.unverified_claims:
        lines.append(f"The export makes {len(report.unverified_claims)} claim(s) about its own anchoring. Claims "
                     f"inside an export are not verified and count for nothing; supply the anchored checkpoints "
                     f"with --anchors.")
    lines.append(f"Verdict: {_LABELS[report.verdict]}")
    return "\n".join(_printable(line) for line in lines)


if __name__ == "__main__":
    sys.exit(main())
