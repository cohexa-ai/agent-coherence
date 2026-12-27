# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Verify an evidence export offline.

Each check answers ``pass``, ``fail`` or ``cannot_tell``, and so does the
report: any failure fails it, otherwise any "cannot tell" makes it cannot
tell, and only an export on which every check passes passes. "Cannot tell" is
never counted as a pass. ``docs/usage/evidence-format.md`` says what each
check covers.

Trust comes only from the auditor's own inputs: key fingerprints received
apart from the export, and checkpoints fetched from the anchor. Whatever the
export says about its own keys or anchoring is checked against those, or
reported as unverified.
"""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import pairwise
from typing import Any

from ccs.replay.evidence.format import (
    COMPLIANCE_MODE,
    TOMBSTONE_DOMAIN,
    AnchoredCheckpoint,
    Checkpoint,
    Entry,
    EvidenceExport,
    KeyEntry,
    canonical_json,
    is_digest,
    is_known_version,
    key_fingerprint,
    leaf_hash,
    leaf_hash_from_body,
    merkle_roots,
    verify_consistency,
    verify_inclusion,
)

PASS, FAIL, CANNOT_TELL = "pass", "fail", "cannot_tell"
_RANK = {PASS: 0, CANNOT_TELL: 1, FAIL: 2}

SignatureCheck = Callable[[bytes, bytes, bytes], bool]


class EvidenceCryptoUnavailable(RuntimeError):
    """The Ed25519 library is not installed: ``pip install 'agent-coherence[evidence]'``."""


@dataclass(frozen=True)
class Finding:
    verdict: str
    message: str
    first_seq: int | None = None  # the leaves the finding is about: first_seq <= seq < end_seq
    end_seq: int | None = None
    from_ms: int | None = None  # a gap entry's span, in milliseconds since the Unix epoch
    to_ms: int | None = None


@dataclass(frozen=True)
class CheckResult:
    name: str
    findings: tuple[Finding, ...]

    @property
    def verdict(self) -> str:
        return worst(finding.verdict for finding in self.findings)


@dataclass(frozen=True)
class EvidenceReport:
    log_id: str
    kind: str
    tree_size: int
    format_version: int
    checks: tuple[CheckResult, ...]
    unverified_claims: tuple[Any, ...]

    @property
    def verdict(self) -> str:
        return worst(check.verdict for check in self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict": self.verdict,
            "log_id": self.log_id,
            "kind": self.kind,
            "tree_size": self.tree_size,
            "format_version": self.format_version,
            "checks": [
                {"name": check.name, "verdict": check.verdict,
                 "findings": [_finding_dict(finding) for finding in check.findings]}
                for check in self.checks
            ],
            "unverified_claims": list(self.unverified_claims),
        }


def worst(verdicts: Iterable[str]) -> str:
    """The combined verdict; nothing checked is "cannot tell", never a pass."""
    ranked = list(verdicts)
    return max(ranked, key=_RANK.__getitem__) if ranked else CANNOT_TELL


def _finding_dict(finding: Finding) -> dict[str, Any]:
    fields = {"verdict": finding.verdict, "message": finding.message, "first_seq": finding.first_seq,
              "end_seq": finding.end_seq, "from_ms": finding.from_ms, "to_ms": finding.to_ms}
    return {name: value for name, value in fields.items() if value is not None}


# --- entry point -----------------------------------------------------------------


@dataclass(frozen=True)
class _Context:
    export: EvidenceExport
    anchors: tuple[AnchoredCheckpoint, ...]
    leaf_hashes: dict[int, bytes]
    keys: dict[str, KeyEntry]
    key_order: dict[str, int]
    roots: dict[int, bytes] | None  # full export only: the tree root at each size a check needs
    signature_ok: SignatureCheck
    tombstones: tuple[tuple[int, Mapping[str, Any], Mapping[str, Any]], ...]
    backed_redactions: frozenset[int]  # redacts_seq of every carried tombstone that has a string signature
    proofs: dict[tuple[int, int], Any]  # first consistency proof for each (from_size, to_size)


def verify_evidence(export: EvidenceExport, *, fingerprints: Mapping[str, str] | None = None,
                    anchors: Sequence[AnchoredCheckpoint] | None = None) -> EvidenceReport:
    """Run every check on *export*.

    *fingerprints* maps key ids to the fingerprints the auditor received apart
    from the export; *anchors* are the checkpoints the auditor fetched from
    the anchor. Leaving either out makes the checks that need it cannot tell.
    """
    context = _context(export, tuple(anchors or ()), _ed25519_verifier())
    tree_check = _check_tree if export.kind == "full" else _check_inclusion
    checks = (
        _check_records(context),
        tree_check(context),
        _check_keys(context, fingerprints),
        _check_signatures(context),
        _check_consistency(context),
        _check_anchors(context),
        _check_gaps(context),
    )
    return EvidenceReport(export.log_id, export.kind, export.tree_size, export.format_version,
                          checks, export.anchor_claims)


def _ed25519_verifier() -> SignatureCheck:
    try:
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    except ImportError as exc:
        raise EvidenceCryptoUnavailable(
            "checking Ed25519 signatures needs the cryptography package: "
            "pip install 'agent-coherence[evidence]'"
        ) from exc

    def signature_ok(public_key: bytes, signature: bytes, message: bytes) -> bool:
        try:
            Ed25519PublicKey.from_public_bytes(public_key).verify(signature, message)
        except (InvalidSignature, ValueError):
            return False
        return True

    return signature_ok


def _entry_hash(entry: Entry, format_version: int) -> bytes:
    if entry.leaf is not None:
        return leaf_hash(entry.leaf)
    # Every leaf of an export has the export's format version, so a withheld entry does not repeat it.
    return leaf_hash_from_body(format_version, entry.seq, entry.withheld_kind, entry.body_sha256)


def _context(export: EvidenceExport, anchors: tuple[AnchoredCheckpoint, ...],
             signature_ok: SignatureCheck) -> _Context:
    # Keyed by seq, so a repeated seq keeps only its last entry's hash; the records check fails the repeat.
    leaf_hashes = {entry.seq: _entry_hash(entry, export.format_version) for entry in export.entries}
    keys: dict[str, KeyEntry] = {}
    for key in export.keys:
        keys.setdefault(key.key_id, key)
    key_order = {key_id: index for index, key_id in enumerate(keys)}
    tombstones = tuple(_tombstones(export))
    # Only integer sequence numbers can name a leaf; the value is untrusted and may be unhashable.
    backed = frozenset(redacts for _seq, leaf, header in tombstones if isinstance(leaf.get("signature"), str)
                       for redacts in (header.get("redacts_seq"),)
                       if isinstance(redacts, int) and not isinstance(redacts, bool))
    proofs: dict[tuple[int, int], Any] = {}
    for proof in export.consistency_proofs:
        proofs.setdefault((proof.from_size, proof.to_size), proof)
    return _Context(export, anchors, leaf_hashes, keys, key_order, _full_roots(export, leaf_hashes, anchors),
                    signature_ok, tombstones, backed, proofs)


def _full_roots(export: EvidenceExport, leaf_hashes: dict[int, bytes],
                anchors: tuple[AnchoredCheckpoint, ...]) -> dict[int, bytes] | None:
    if export.kind != "full" or not _runs_from_zero([entry.seq for entry in export.entries], export.tree_size):
        return None
    sizes = [cp.tree_size for cp in export.checkpoints] + [a.checkpoint.tree_size for a in anchors]
    return merkle_roots([leaf_hashes[seq] for seq in range(export.tree_size)], sizes)


def _runs_from_zero(seqs: Sequence[int], size: int) -> bool:
    # Compared item by item: the tree size is untrusted and may be far too large to build a range list for.
    return len(seqs) == size and all(seq == index for index, seq in enumerate(seqs))


# --- records: every carried leaf, payload and redaction ---------------------------


def _check_records(context: _Context) -> CheckResult:
    export = context.export
    findings = [
        *_sequence_findings(export),
        *(Finding(FAIL, f"leaf {entry.seq}: {problem}", entry.seq, entry.seq + 1)
          for entry in export.entries for problem in _entry_problems(entry, context)),
    ]
    if not findings:
        withheld = [entry.seq for entry in export.entries if entry.leaf is None]
        count = len(export.entries)
        findings.append(Finding(PASS, f"{count} {_number(count, 'leaf is', 'leaves are')} well formed and every "
                                      f"payload matches its digest; leaves withheld under a signed tombstone: "
                                      f"{len(withheld)}"))
        if export.kind == "subset":
            # Leaving a tombstone out of a subset hides who else ordered a redaction.
            findings.extend(
                Finding(CANNOT_TELL, f"leaf {seq} is withheld, and a subset need not carry every tombstone that "
                                     f"names it: only a full export shows every party that ordered its redaction",
                        seq, seq + 1)
                for seq in withheld
            )
    return CheckResult("records", tuple(findings))


def _sequence_findings(export: EvidenceExport) -> list[Finding]:
    seqs = [entry.seq for entry in export.entries]
    if export.kind == "full" and not _runs_from_zero(seqs, export.tree_size):
        return [Finding(FAIL, f"a full export lists every leaf from 0 to {export.tree_size - 1} once, in order; "
                              f"this one lists {len(seqs)} entries that do not")]
    if export.kind == "subset" and (any(a >= b for a, b in pairwise(seqs)) or any(s >= export.tree_size for s in seqs)):
        return [Finding(FAIL, f"a subset export lists distinct leaves in rising order, each below the tree size "
                              f"{export.tree_size}; this one does not")]
    return []


def _entry_problems(entry: Entry, context: _Context) -> list[str]:
    if entry.leaf is None:
        return _redaction_problems(entry, context)
    return _leaf_problems(entry.leaf, entry.seq, entry.payload, context)


def _leaf_problems(leaf: Mapping[str, Any], seq: int, payload: bytes | None, context: _Context) -> list[str]:
    kind = leaf.get("kind")
    if not isinstance(kind, str) or kind not in _LEAF_FIELDS:
        return [f"kind {kind!r} is not record, tombstone or gap"]
    problems = [f"field {name} does not belong in a {kind} leaf" for name in sorted(set(leaf) - _LEAF_FIELDS[kind])]
    version = leaf.get("format_version")
    if not is_known_version(version):
        problems.append(f"format version {version!r} is not one this verifier reads")
    elif version != context.export.format_version:
        # A withheld leaf is hashed with the export's version, so every leaf must share it.
        problems.append(f"format version {version} differs from the export's {context.export.format_version}")
    if isinstance(leaf.get("seq"), bool) or leaf.get("seq") != seq:
        problems.append(f"the leaf document says seq {leaf.get('seq')!r}")
    if payload is not None and kind != "record":
        problems.append(f"a {kind} leaf carries no payload")
    if not isinstance(leaf.get("header"), dict):
        return [*problems, "the header is not an object"]
    return [*problems, *_KIND_PROBLEMS[kind](leaf, seq, payload, context)]


def _record_problems(leaf: Mapping[str, Any], _seq: int, payload: bytes | None, _context: _Context) -> list[str]:
    if payload is None:
        return ["the payload is missing, and no tombstone withholds this leaf"]
    if hashlib.sha256(payload).hexdigest() != leaf.get("payload_sha256"):
        return ["the payload does not match the digest the leaf commits to"]
    return []


def _tombstone_problems(leaf: Mapping[str, Any], seq: int, _payload: bytes | None, context: _Context) -> list[str]:
    header, problems = leaf["header"], []
    if not isinstance(leaf.get("signature"), str):
        problems.append("the tombstone is not signed")
    if not isinstance(header.get("actor"), str) or not header.get("actor"):
        problems.append("the tombstone names no actor")
    if not isinstance(header.get("key_id"), str):
        problems.append("the tombstone names no signing key")
    redacts, digest = header.get("redacts_seq"), header.get("redacted_leaf_hash")
    if isinstance(redacts, bool) or not isinstance(redacts, int) or not 0 <= redacts < seq:
        problems.append("redacts_seq does not name an earlier leaf")
    elif not is_digest(digest):
        problems.append("redacted_leaf_hash is not 64 lowercase hex digits")
    elif redacts in context.leaf_hashes and context.leaf_hashes[redacts].hex() != digest:
        problems.append(f"the hash it keeps for leaf {redacts} is not that leaf's hash")
    return problems


def _gap_problems(leaf: Mapping[str, Any], _seq: int, _payload: bytes | None, _context: _Context) -> list[str]:
    return [] if _gap_span(leaf) else ["from_ms and to_ms are not integers with 0 <= from_ms <= to_ms"]


_LEAF_FIELDS = {
    "record": frozenset({"format_version", "seq", "kind", "header", "payload_sha256"}),
    "tombstone": frozenset({"format_version", "seq", "kind", "header", "signature"}),
    "gap": frozenset({"format_version", "seq", "kind", "header"}),
}
_KIND_PROBLEMS = {"record": _record_problems, "tombstone": _tombstone_problems, "gap": _gap_problems}


def _redaction_problems(entry: Entry, context: _Context) -> list[str]:
    # A withheld gap entry would hide that records may be missing, and a withheld tombstone who ordered a
    # redaction. The leaf hash commits to the kind, so neither can be withheld under the label of a record.
    if entry.withheld_kind != "record":
        return [f"the withheld leaf's kind is {entry.withheld_kind!r}; only a record may be withheld"]
    # The tombstone's own check compares the hash it keeps with this leaf's.
    if entry.seq in context.backed_redactions:
        return []
    return ["the leaf is withheld, and no signed tombstone in the export names it"]


def _tombstones(export: EvidenceExport) -> list[tuple[int, Mapping[str, Any], Mapping[str, Any]]]:
    """(seq, leaf, header) of every carried tombstone whose header is an object."""
    return [(entry.seq, entry.leaf, entry.leaf["header"]) for entry in export.entries
            if entry.leaf is not None and entry.leaf.get("kind") == "tombstone"
            and isinstance(entry.leaf.get("header"), dict)]


def _gap_span(leaf: Mapping[str, Any]) -> tuple[int, int] | None:
    header = leaf.get("header")
    if not isinstance(header, dict):
        return None
    start, end = header.get("from_ms"), header.get("to_ms")
    if any(isinstance(v, bool) or not isinstance(v, int) for v in (start, end)) or not 0 <= start <= end:
        return None
    return start, end


# --- tree (full) and inclusion (subset) ---------------------------------------------


def _check_tree(context: _Context) -> CheckResult:
    export, roots = context.export, context.roots
    if roots is None:
        return CheckResult("tree", (Finding(FAIL, "the leaves do not run from 0 to the tree size, so the tree "
                                                  "cannot be rebuilt"),))
    findings, matched = [], 0
    for cp in sorted(export.checkpoints, key=lambda cp: cp.tree_size):
        if cp.tree_size > export.tree_size:
            findings.append(Finding(FAIL, f"the checkpoint at size {cp.tree_size} is beyond the export's "
                                          f"{export.tree_size} leaves"))
        elif roots[cp.tree_size] != cp.root_hash:
            findings.append(Finding(FAIL, f"the leaves do not hash to the root the checkpoint at size "
                                          f"{cp.tree_size} signs: one of {_span(matched, cp.tree_size)} differs "
                                          f"from what it signed", matched, cp.tree_size))
        else:
            matched = max(matched, cp.tree_size)
    if not findings:
        findings.append(Finding(PASS, f"the {export.tree_size} leaves hash to the root each of the "
                                      f"{len(export.checkpoints)} checkpoints signs", 0, export.tree_size))
    return CheckResult("tree", tuple(findings))


def _check_inclusion(context: _Context) -> CheckResult:
    export = context.export
    head = _head_checkpoint(export)
    if head is None:
        return CheckResult("inclusion", (Finding(FAIL, f"no checkpoint signs the tree size {export.tree_size}"),))
    findings = [
        Finding(FAIL, f"leaf {entry.seq}: the inclusion proof does not lead to the root of the checkpoint at "
                      f"size {head.tree_size}", entry.seq, entry.seq + 1)
        for entry in export.entries
        if not verify_inclusion(entry.seq, head.tree_size, _entry_hash(entry, export.format_version),
                                entry.inclusion_proof or (), head.root_hash)
    ]
    if not findings:
        findings.append(Finding(PASS, f"each of the {len(export.entries)} leaves is proven to be in the tree of "
                                      f"size {head.tree_size}"))
    return CheckResult("inclusion", tuple(findings))


def _head_checkpoint(export: EvidenceExport) -> Checkpoint | None:
    heads = [cp for cp in export.checkpoints if cp.tree_size == export.tree_size]
    return heads[-1] if heads else None


# --- keys: fingerprints, validity ranges and rotations ------------------------------


def _check_keys(context: _Context, fingerprints: Mapping[str, str] | None) -> CheckResult:
    findings = [*_fingerprint_findings(context.export.keys, fingerprints), *_range_findings(context.export.keys),
                *_rotation_findings(context)]
    return CheckResult("keys", tuple(findings))


def _fingerprint_findings(keys: Sequence[KeyEntry], fingerprints: Mapping[str, str] | None) -> list[Finding]:
    if not keys:
        return [Finding(FAIL, "the export lists no signing key")]
    if fingerprints is None:
        return [Finding(CANNOT_TELL, "no key fingerprints were supplied: the keys come only from the export, so "
                                     "its signatures do not show who signed")]
    listed = {key.key_id for key in keys}
    return [
        *(_fingerprint_finding(key, fingerprints.get(key.key_id)) for key in keys),
        *(Finding(CANNOT_TELL, f"a fingerprint was supplied for key {key_id}, which the export does not list: the "
                               f"log may have rotated to that key after the export ends")
          for key_id in sorted(set(fingerprints) - listed)),
    ]


def _fingerprint_finding(key: KeyEntry, supplied: str | None) -> Finding:
    actual = key_fingerprint(key.public_key)
    if supplied is None:
        return Finding(CANNOT_TELL, f"no fingerprint was supplied for key {key.key_id}")
    if supplied != actual:
        return Finding(FAIL, f"key {key.key_id} has fingerprint {actual}; the supplied fingerprint is {supplied}")
    return Finding(PASS, f"key {key.key_id} matches its supplied fingerprint")


def _range_findings(keys: Sequence[KeyEntry]) -> list[Finding]:
    # Successive keys may share one boundary size (both may sign a checkpoint
    # there), never more; only the last key may stay open.
    return [Finding(FAIL, f"key {later.key_id} becomes valid before key {earlier.key_id} stops being valid")
            for earlier, later in pairwise(keys)
            if earlier.valid_to_size is None or later.valid_from_size < earlier.valid_to_size]


def _rotation_findings(context: _Context) -> list[Finding]:
    findings, witnessed = [], set()
    for earlier, later in pairwise(context.export.checkpoints):
        before, after = context.key_order.get(earlier.key_id), context.key_order.get(later.key_id)
        if before is None or after != before + 1:
            continue  # not a rotation to the next key; the signature and consistency checks still cover the pair
        witnessed.add(earlier.key_id)  # history order: the rotation from this key to the next one
        problem = _pair_problem(context, earlier, later)
        message = f"the rotation from key {earlier.key_id} to key {later.key_id} between sizes " \
                  f"{earlier.tree_size} and {later.tree_size}"
        findings.append(Finding(FAIL, f"{message}: {problem}") if problem
                        else Finding(PASS, f"{message} is backed by a consistency proof"))
    findings.extend(Finding(FAIL, f"no adjacent checkpoints record the rotation from key {key.key_id} to key "
                                  f"{following.key_id} with a consistency proof")
                    for key, following in pairwise(context.keys.values()) if key.key_id not in witnessed)
    return findings


def _pair_problem(context: _Context, earlier: Checkpoint, later: Checkpoint) -> str | None:
    if earlier.tree_size == later.tree_size:
        return None if earlier.root_hash == later.root_hash else \
            f"two checkpoints at size {later.tree_size} sign different roots"
    proof = context.proofs.get((earlier.tree_size, later.tree_size))
    if proof is None:
        return f"the export has no consistency proof from size {earlier.tree_size} to size {later.tree_size}"
    if not verify_consistency(earlier.tree_size, later.tree_size, earlier.root_hash, later.root_hash, proof.path):
        return f"the consistency proof from size {earlier.tree_size} to size {later.tree_size} does not verify"
    return None


# --- signatures ---------------------------------------------------------------------


def _check_signatures(context: _Context) -> CheckResult:
    export, findings = context.export, []
    for cp in export.checkpoints:
        if problem := _checkpoint_signature_problem(context, cp):
            findings.append(Finding(FAIL, f"checkpoint at size {cp.tree_size}: {problem}"))
    signed = [(seq, leaf) for seq, leaf, _header in context.tombstones if isinstance(leaf.get("signature"), str)]
    for seq, leaf in signed:
        if problem := _tombstone_signature_problem(context, seq, leaf):
            findings.append(Finding(FAIL, f"tombstone at leaf {seq}: {problem}", seq, seq + 1))
    for anchor in context.anchors:
        if problem := _checkpoint_signature_problem(context, anchor.checkpoint):
            findings.append(Finding(FAIL, f"anchored checkpoint at size {anchor.checkpoint.tree_size}: {problem}"))
    if not findings:
        findings.append(Finding(PASS, f"{len(export.checkpoints)} checkpoint, {len(signed)} tombstone and "
                                      f"{len(context.anchors)} anchored-checkpoint signatures verify under keys "
                                      f"valid at their sizes"))
    return CheckResult("signatures", tuple(findings))


def _checkpoint_signature_problem(context: _Context, cp: Checkpoint) -> str | None:
    return _signature_problem(context, cp.key_id, cp.tree_size, cp.signature, cp.signed_message)


def _tombstone_signature_problem(context: _Context, seq: int, leaf: Mapping[str, Any]) -> str | None:
    try:
        signature = base64.b64decode(leaf["signature"], validate=True)
    except ValueError:  # binascii.Error is a ValueError; non-ASCII text raises ValueError
        return "the signature is not standard base64"
    body = {name: value for name, value in leaf.items() if name != "signature"}
    # A tombstone at leaf n is first covered by a tree of size n + 1.
    return _signature_problem(context, leaf["header"].get("key_id"), seq + 1, signature,
                              TOMBSTONE_DOMAIN + canonical_json(body))


def _signature_problem(context: _Context, key_id: Any, size: int, signature: bytes, message: bytes) -> str | None:
    key = context.keys.get(key_id) if isinstance(key_id, str) else None
    if key is None:
        return f"signed by key {key_id!r}, which the export's key history does not list"
    if not key.is_valid_at(size):
        return f"key {key_id} is not valid at size {size}"
    if not context.signature_ok(key.public_key, signature, message):
        return f"the signature does not verify under key {key_id}"
    return None


# --- consistency between the export's checkpoints ------------------------------------


def _check_consistency(context: _Context) -> CheckResult:
    export = context.export
    if not export.checkpoints:
        return CheckResult("consistency", (Finding(FAIL, "the export carries no checkpoint"),))
    findings = [Finding(FAIL, f"the checkpoint at size {cp.tree_size} belongs to log {cp.log_id!r}")
                for cp in export.checkpoints if cp.log_id != export.log_id]
    if export.checkpoints[-1].tree_size != export.tree_size:
        findings.append(Finding(FAIL, f"the last checkpoint is at size {export.checkpoints[-1].tree_size}; the "
                                      f"export's tree size is {export.tree_size}"))
    for earlier, later in pairwise(export.checkpoints):
        if problem := _pair_problem(context, earlier, later):
            findings.append(Finding(FAIL, problem))
    if not findings:
        findings.append(Finding(PASS, f"each of the {len(export.checkpoints) - 1} adjacent pairs of checkpoints "
                                      f"is consistent"))
    return CheckResult("consistency", tuple(findings))


# --- anchors: coverage from the auditor's anchored checkpoints only ------------------


def _check_anchors(context: _Context) -> CheckResult:
    size = context.export.tree_size
    if not context.anchors:
        return CheckResult("anchors", (Finding(CANNOT_TELL, "no anchored checkpoints were supplied, so nothing "
                                                            "outside the export shows its leaves were not "
                                                            "rewritten", 0, size),))
    findings = [_anchor_finding(context, anchor) for anchor in context.anchors]
    covered = max((anchor.checkpoint.tree_size for anchor, finding in zip(context.anchors, findings)
                   if finding.verdict == PASS), default=0)
    if covered:
        findings.append(Finding(PASS, f"{_span(0, covered)} {_number(covered, 'is', 'are')} covered by anchored "
                                      f"checkpoints", 0, covered))
    if covered < size:
        unanchored = size - covered
        findings.append(Finding(CANNOT_TELL, f"{_span(covered, size)} {_number(unanchored, 'lies', 'lie')} after the "
                                             f"last anchored checkpoint counted: nothing shows "
                                             f"{_number(unanchored, 'it was', 'they were')} not rewritten or that "
                                             f"the log did not hold more", covered, size))
    return CheckResult("anchors", tuple(findings))


def _anchor_finding(context: _Context, anchor: AnchoredCheckpoint) -> Finding:
    cp, export = anchor.checkpoint, context.export
    prefix = f"anchored checkpoint at size {cp.tree_size}"
    if cp.log_id != export.log_id:
        # One key may sign several logs with identical leaves; coverage only counts for this log.
        return Finding(FAIL, f"{prefix}: it belongs to log {cp.log_id!r}, not to this export's log")
    if _checkpoint_signature_problem(context, cp):
        return Finding(FAIL, f"{prefix}: its signature does not verify (see the signatures check)")
    if cp.tree_size > export.tree_size:
        return Finding(FAIL, f"{prefix}: the export ends at size {export.tree_size}, so "
                             f"{_span(export.tree_size, cp.tree_size)} that the anchor covers are missing",
                       export.tree_size, cp.tree_size)
    root = _export_root(context, cp.tree_size)
    if root is None:
        return Finding(FAIL, f"{prefix}: the export carries no checkpoint at that size to compare it with")
    if root != cp.root_hash:
        return Finding(FAIL, f"{prefix}: the export's root at that size differs, so {_span(0, cp.tree_size)} were "
                             f"changed after it was anchored", 0, cp.tree_size)
    if anchor.mode != COMPLIANCE_MODE or anchor.retain_until <= anchor.fetched_at:
        return Finding(CANNOT_TELL, f"{prefix} is not counted: its retention is {anchor.mode!r} until "
                                    f"{anchor.retain_until.isoformat()}, fetched at {anchor.fetched_at.isoformat()}; "
                                    f"only a {COMPLIANCE_MODE} lock still in force when fetched shows the key holder "
                                    f"could not rewrite it")
    return Finding(PASS, f"{prefix} matches the export ({COMPLIANCE_MODE} lock until "
                         f"{anchor.retain_until.isoformat()})")


def _export_root(context: _Context, size: int) -> bytes | None:
    """The export's root at *size*: rebuilt from the leaves of a full export, else signed by its checkpoints."""
    if context.roots is not None:
        return context.roots.get(size)
    roots = [cp.root_hash for cp in context.export.checkpoints if cp.tree_size == size]
    return roots[-1] if roots else None


# --- gap entries --------------------------------------------------------------------


def _check_gaps(context: _Context) -> CheckResult:
    export = context.export
    gaps = [(entry.seq, span) for entry in export.entries
            if entry.leaf is not None and entry.leaf.get("kind") == "gap" and (span := _gap_span(entry.leaf))]
    findings = [
        Finding(CANNOT_TELL, f"leaf {seq} is a gap entry: the writer recorded nothing from {_utc(start)} to "
                             f"{_utc(end)}, so records from that span may be missing", seq, seq + 1, start, end)
        for seq, (start, end) in gaps
    ]
    # The records check fails a withheld gap entry; this check still says the leaf is one, as its hash shows.
    findings.extend(
        Finding(CANNOT_TELL, f"leaf {entry.seq} is a withheld gap entry: its span is withheld with it, so records "
                             f"from a span this export does not show may be missing", entry.seq, entry.seq + 1)
        for entry in export.entries if entry.leaf is None and entry.withheld_kind == "gap"
    )
    if export.kind == "subset":
        # Leaving a gap entry out of a subset hides it as well as withholding it would.
        carried = len({entry.seq for entry in export.entries if entry.seq < export.tree_size})
        findings.append(Finding(CANNOT_TELL, f"this subset export carries {carried} of the {export.tree_size} "
                                             f"leaves, and a leaf a subset leaves out may be a gap entry: only a "
                                             f"full export shows there is none"))
    if not findings:
        count = len(export.entries)
        findings.append(Finding(PASS, f"none of the {count} leaves the export carries is a gap entry"))
    return CheckResult("gaps", tuple(findings))


def _span(first: int, end: int) -> str:
    return f"leaf {first}" if end - first == 1 else f"leaves {first} to {end - 1}"


def _number(count: int, one: str, many: str) -> str:
    return one if count == 1 else many


def _utc(epoch_ms: int) -> str:
    try:
        return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).isoformat(timespec="milliseconds")
    except (OverflowError, OSError, ValueError):
        return f"{epoch_ms} ms since the Unix epoch"
