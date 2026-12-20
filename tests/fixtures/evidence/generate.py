# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Write the evidence-export test vectors that tests/test_evidence_verify.py reads.

Run it from anywhere: ``python tests/fixtures/evidence/generate.py [OUT_DIR]``.
With no argument it rewrites the vectors next to this file. The test suite
fails when a committed vector differs from what this script writes, so edit
the script and regenerate rather than editing a vector by hand.

The two signing keys are TEST-ONLY. Each private key is the SHA-256 of a
public label written below, so anyone can recompute it: a log signed by them
proves nothing outside these tests.

This script implements docs/usage/evidence-format.md on its own, without
importing ``ccs``: its canonical JSON, Merkle tree, proofs and signing are a
second reading of the specification, so the verifier is checked against that
reading and not against itself.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

LOG_ID = "test-log-1"
BASE_MS = 1_767_225_600_000  # 2026-01-01T00:00:00Z
CHECKPOINT_DOMAIN = b"agent-coherence-evidence/1 checkpoint\n"
TOMBSTONE_DOMAIN = b"agent-coherence-evidence/1 tombstone\n"
REDACTED_SEQ, TOMBSTONE_SEQ = 3, 9
NOTE_SEQ = 5  # the record whose header carries a note in the escaping vectors
ACTOR, OTHER_ACTOR = "records-officer@example.test", "another-officer@example.test"
# A leaf hash commits to these fields apart from the rest of the leaf document.
HEAD_FIELDS = ("format_version", "seq", "kind")
# (tree size, signing key): the log rotates from k1 to k2 between sizes 8 and 10.
CHECKPOINTS = ((4, "k1"), (8, "k1"), (10, "k2"), (12, "k2"))
KEY_RANGES = {"k1": (1, 8), "k2": (8, None)}


def test_only_key(name: str) -> Ed25519PrivateKey:
    label = f"agent-coherence evidence test vectors: TEST-ONLY signing key {name}"
    return Ed25519PrivateKey.from_private_bytes(hashlib.sha256(label.encode()).digest())


KEYS = {name: test_only_key(name) for name in KEY_RANGES}
# Written with each object's keys in the order they were built in; every other vector has sorted keys.
KEY_ORDER_KEPT = frozenset({"unsorted_keys.export.json"})


def jcs(value: Any) -> bytes:
    """RFC 8785 form of a value in the format's JSON subset (ASCII keys, no floats)."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def sha(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def public_key(name: str) -> bytes:
    return KEYS[name].public_key().public_bytes_raw()


def reverse_keys(value: Any) -> Any:
    """*value* with every object's keys in reverse code-point order, the opposite of the canonical order."""
    if isinstance(value, dict):
        return {name: reverse_keys(value[name]) for name in sorted(value, reverse=True)}
    if isinstance(value, list):
        return [reverse_keys(item) for item in value]
    return value


# --- RFC 9162 tree, computed by recursion over leaf hashes -------------------


def body_sha256(leaf: dict) -> bytes:
    return sha(jcs({name: value for name, value in leaf.items() if name not in HEAD_FIELDS}))


def leaf_hash(leaf: dict) -> bytes:
    head = {"body_sha256": body_sha256(leaf).hex(), **{name: leaf[name] for name in HEAD_FIELDS}}
    return sha(b"\x00" + jcs(head))


def split(n: int) -> int:
    k = 1
    while k * 2 < n:
        k *= 2
    return k


def mth(hashes: list[bytes]) -> bytes:
    if len(hashes) == 1:
        return hashes[0]
    k = split(len(hashes))
    return sha(b"\x01" + mth(hashes[:k]) + mth(hashes[k:]))


def inclusion_path(index: int, hashes: list[bytes]) -> list[bytes]:
    if len(hashes) == 1:
        return []
    k = split(len(hashes))
    if index < k:
        return inclusion_path(index, hashes[:k]) + [mth(hashes[k:])]
    return inclusion_path(index - k, hashes[k:]) + [mth(hashes[:k])]


def consistency_path(first: int, hashes: list[bytes], complete: bool = True) -> list[bytes]:
    if first == len(hashes):
        return [] if complete else [mth(hashes)]
    k = split(len(hashes))
    if first <= k:
        return consistency_path(first, hashes[:k], complete) + [mth(hashes[k:])]
    return consistency_path(first - k, hashes[k:], False) + [mth(hashes[:k])]


# --- the log ------------------------------------------------------------------


@dataclass
class Log:
    leaves: list[dict] = field(default_factory=list)
    payloads: dict[int, bytes] = field(default_factory=dict)
    withheld: set[int] = field(default_factory=set)  # exported as seq, kind and body digest only

    @property
    def hashes(self) -> list[bytes]:
        return [leaf_hash(leaf) for leaf in self.leaves]


def record(seq: int, outcome: str, note: str | None = None) -> tuple[dict, bytes]:
    payload = jcs({
        "decision": "proceed",
        "inputs": [{"path": f"plans/job-{seq:04d}.md", "version": seq + 1}],
        "outcome": outcome,
    })
    header = {"effect_key": f"job-{seq:04d}", "event": "effect_settled", "time_ms": BASE_MS + seq * 60_000}
    if note is not None:
        header["note"] = note
    leaf = {"format_version": 1, "header": header, "kind": "record", "payload_sha256": sha(payload).hex(), "seq": seq}
    return leaf, payload


def tombstone(seq: int, redacted: dict, signed: bool, actor: str = ACTOR) -> dict:
    header = {
        "actor": actor,
        "key_id": "k2",
        "reason": "erasure request",
        "redacted_leaf_hash": leaf_hash(redacted).hex(),
        "redacts_seq": redacted["seq"],
        "time_ms": BASE_MS + seq * 60_000,
    }
    leaf = {"format_version": 1, "header": header, "kind": "tombstone", "seq": seq}
    if signed:
        leaf["signature"] = b64(KEYS["k2"].sign(TOMBSTONE_DOMAIN + jcs(leaf)))
    return leaf


def gap(seq: int) -> dict:
    header = {"from_ms": BASE_MS + 5 * 60_000 + 1, "reason": "writer restarted", "to_ms": BASE_MS + 7 * 60_000 - 1}
    return {"format_version": 1, "header": header, "kind": "gap", "seq": seq}


def build_log(size: int = 12, *, sign_tombstone: bool = True, gap_seq: int | None = None,
              rewritten_seq: int | None = None, note: str | None = None) -> Log:
    log = Log()
    for seq in range(size):
        if seq == TOMBSTONE_SEQ:
            log.leaves.append(tombstone(seq, log.leaves[REDACTED_SEQ], sign_tombstone))
            log.withheld.add(REDACTED_SEQ)
        elif seq == gap_seq:
            log.leaves.append(gap(seq))
        else:
            outcome = "rejected" if seq == rewritten_seq else "confirmed"
            leaf, payload = record(seq, outcome, note if seq == NOTE_SEQ else None)
            log.leaves.append(leaf)
            log.payloads[seq] = payload
    return log


def withhold(log: Log, redacts_seq: int, actor: str = ACTOR) -> Log:
    """Append a signed tombstone that names leaf *redacts_seq*, and withhold that leaf from exports."""
    seq = len(log.leaves)
    log.leaves.append(tombstone(seq, log.leaves[redacts_seq], True, actor))
    log.withheld.add(redacts_seq)
    return log


# --- exports and the auditor's inputs -----------------------------------------


def checkpoint(log: Log, size: int, key_id: str, log_id: str = LOG_ID) -> dict:
    body = {
        "format_version": 1,
        "key_id": key_id,
        "log_id": log_id,
        "root_hash": mth(log.hashes[:size]).hex(),
        "time_ms": BASE_MS + size * 60_000,
        "tree_size": size,
    }
    return {**body, "signature": b64(KEYS[key_id].sign(CHECKPOINT_DOMAIN + jcs(body)))}


def entry(log: Log, seq: int) -> dict:
    leaf = log.leaves[seq]
    if seq in log.withheld:
        return {"body_sha256": body_sha256(leaf).hex(), "kind": leaf["kind"], "seq": seq}
    if seq in log.payloads:
        return {"leaf": leaf, "payload": b64(log.payloads[seq]), "seq": seq}
    return {"leaf": leaf, "seq": seq}


def export(log: Log, checkpoints: tuple[tuple[int, str], ...] = CHECKPOINTS, *,
           subset: tuple[int, ...] | None = None, anchor_claims: list | None = None) -> dict:
    hashes = log.hashes
    entries = [entry(log, seq) for seq in range(len(log.leaves))]
    if subset is not None:
        entries = [{**e, "inclusion_proof": [h.hex() for h in inclusion_path(e["seq"], hashes)]}
                   for e in entries if e["seq"] in subset]
    sizes = [size for size, _key in checkpoints]
    document = {
        "checkpoints": [checkpoint(log, size, key_id) for size, key_id in checkpoints],
        "consistency_proofs": [
            {"from_size": a, "path": [h.hex() for h in consistency_path(a, hashes[:b])], "to_size": b}
            for a, b in zip(sizes, sizes[1:]) if a != b
        ],
        "entries": entries,
        "format": "agent-coherence-evidence-export",
        "format_version": 1,
        "keys": [
            {"key_id": name, "public_key": b64(public_key(name)), "valid_from_size": low, "valid_to_size": high}
            for name, (low, high) in KEY_RANGES.items()
        ],
        "kind": "full" if subset is None else "subset",
        "log_id": LOG_ID,
        "tree_size": len(log.leaves),
    }
    if anchor_claims is not None:
        document["anchor_claims"] = anchor_claims
    return document


def anchors(log: Log, checkpoints: tuple[tuple[int, str], ...] = CHECKPOINTS, log_id: str = LOG_ID) -> dict:
    return {
        "anchors": [
            {
                "checkpoint": checkpoint(log, size, key_id, log_id),
                "retention": {
                    "fetched_at": "2026-02-01T00:00:00Z",
                    "mode": "compliance",
                    "retain_until": "2033-01-01T00:00:00Z",
                    "source": f"s3://example-anchor-bucket/{log_id}/checkpoint-{size:06d}.json",
                },
            }
            for size, key_id in checkpoints
        ],
        "format": "agent-coherence-evidence-anchors",
        "format_version": 1,
    }


def fingerprints(**overrides: str) -> dict:
    values = {name: sha(public_key(name)).hex() for name in KEYS}
    return {"fingerprints": {**values, **overrides}, "format": "agent-coherence-evidence-keys", "format_version": 1}


def vectors() -> dict[str, dict]:
    valid = build_log()
    valid_export = export(valid)
    edited = copy.deepcopy(valid_export)
    edited["entries"][5]["payload"] = b64(record(5, "rejected")[1])
    without_proof = copy.deepcopy(valid_export)
    without_proof["consistency_proofs"] = [
        p for p in without_proof["consistency_proofs"] if (p["from_size"], p["to_size"]) != (8, 10)
    ]
    unsigned, gapped = build_log(sign_tombstone=False), build_log(gap_seq=6)
    # A signed tombstone appended later withholds the gap entry; only a record may be withheld.
    gap_withheld, after_gap = withhold(build_log(gap_seq=6), 6), (*CHECKPOINTS, (13, "k2"))
    # Tombstone 9 is withheld and record 3 redacted again under another actor; only a record may be withheld.
    reattributed = withhold(withhold(build_log(), TOMBSTONE_SEQ, OTHER_ACTOR), REDACTED_SEQ, OTHER_ACTOR)
    after_reattribution = (*CHECKPOINTS, (14, "k2"))
    claim = {"location": f"s3://example-anchor-bucket/{LOG_ID}/checkpoint-000012.json", "tree_size": 12}
    # RFC 8785 writes non-ASCII text as raw UTF-8 and never escapes "/".
    non_ascii = build_log(note="é is 2 bytes, € 3 and 𝄞 4 in UTF-8")
    solidus = build_log(note="see plans/job-0005.md")
    subset = export(valid, subset=(REDACTED_SEQ, 5, TOMBSTONE_SEQ))
    # A fork whose leaf 8 differs supplies the checkpoint at size 10 and the proof from 8 to 10. Both
    # verify; only the honest proof from 10 to 12 derives another root at 10, a size not a power of two.
    fork, forked_subset = build_log(rewritten_seq=8), copy.deepcopy(subset)
    forked_subset["checkpoints"][2] = checkpoint(fork, 10, "k2")
    forked_subset["consistency_proofs"][1]["path"] = [h.hex() for h in consistency_path(8, fork.hashes[:10])]
    return {
        "valid.export.json": valid_export,
        "unsorted_keys.export.json": reverse_keys(valid_export),
        "non_ascii_header.export.json": export(non_ascii),
        "non_ascii_header.anchors.json": anchors(non_ascii),
        "solidus_header.export.json": export(solidus),
        "solidus_header.anchors.json": anchors(solidus),
        "anchors.json": anchors(valid),
        "anchors_through_10.json": anchors(valid, CHECKPOINTS[:3]),
        # The same leaves and keys under another log id: signatures and roots match, the log does not.
        "other_log.anchors.json": anchors(valid, log_id="test-log-2"),
        "keys.json": fingerprints(),
        "keys_wrong_fingerprint.json": fingerprints(k2=sha(test_only_key("k3").public_key().public_bytes_raw()).hex()),
        "edited_payload.export.json": edited,
        "truncated.export.json": export(build_log(11), (*CHECKPOINTS[:3], (11, "k2"))),
        "rotation_without_proof.export.json": without_proof,
        "unsigned_tombstone.export.json": export(unsigned),
        "unsigned_tombstone.anchors.json": anchors(unsigned),
        "gap.export.json": export(gapped),
        "gap.anchors.json": anchors(gapped),
        "gap_withheld.export.json": export(gap_withheld, after_gap),
        "gap_withheld.anchors.json": anchors(gap_withheld, after_gap),
        "tombstone_withheld.export.json": export(reattributed, after_reattribution),
        "tombstone_withheld.anchors.json": anchors(reattributed, after_reattribution),
        "subset.export.json": subset,
        "forked_checkpoint_subset.export.json": forked_subset,
        "rewritten.export.json": export(build_log(rewritten_seq=1), anchor_claims=[claim]),
        # A subset carries no leaves to rebuild the tree from: only the anchors show the rewrite.
        "rewritten_subset.export.json": export(build_log(rewritten_seq=1), subset=(REDACTED_SEQ, 5, TOMBSTONE_SEQ)),
    }


def main(argv: list[str]) -> int:
    out_dir = Path(argv[1]) if len(argv) > 1 else Path(__file__).resolve().parent
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, document in vectors().items():
        text = json.dumps(document, indent=2, sort_keys=name not in KEY_ORDER_KEPT, ensure_ascii=False) + "\n"
        (out_dir / name).write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
