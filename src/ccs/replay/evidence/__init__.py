# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Offline verification of evidence exports.

An evidence export is a signed, append-only log of records: each leaf is the
RFC 8785 canonical JSON of a header and a payload digest, the leaves form an
RFC 9162 Merkle tree, and Ed25519-signed checkpoints commit to its root.
``docs/usage/evidence-format.md`` is the specification.

The verifier reads files only and never opens a network connection. Every
check answers pass, fail or cannot tell. Signature checks need the
``cryptography`` package, installed by the ``evidence`` extra; without it
:func:`verify_evidence` raises :class:`EvidenceCryptoUnavailable`.
"""

from __future__ import annotations

from ccs.replay.evidence.format import (
    FORMAT_VERSIONS,
    AnchoredCheckpoint,
    Checkpoint,
    ConsistencyProof,
    Entry,
    EvidenceExport,
    EvidenceFormatError,
    KeyEntry,
    canonical_json,
    key_fingerprint,
    leaf_hash,
    load_json_file,
    merkle_leaf_hash,
    merkle_roots,
    parse_anchors,
    parse_export,
    parse_fingerprints,
    verify_consistency,
    verify_inclusion,
)
from ccs.replay.evidence.verify import (
    CANNOT_TELL,
    FAIL,
    PASS,
    CheckResult,
    EvidenceCryptoUnavailable,
    EvidenceReport,
    Finding,
    verify_evidence,
)

__all__ = [
    "CANNOT_TELL",
    "FAIL",
    "FORMAT_VERSIONS",
    "PASS",
    "AnchoredCheckpoint",
    "CheckResult",
    "Checkpoint",
    "ConsistencyProof",
    "Entry",
    "EvidenceCryptoUnavailable",
    "EvidenceExport",
    "EvidenceFormatError",
    "EvidenceReport",
    "Finding",
    "KeyEntry",
    "canonical_json",
    "key_fingerprint",
    "leaf_hash",
    "load_json_file",
    "merkle_leaf_hash",
    "merkle_roots",
    "parse_anchors",
    "parse_export",
    "parse_fingerprints",
    "verify_consistency",
    "verify_evidence",
    "verify_inclusion",
]
