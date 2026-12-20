# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The offline evidence verifier against committed test vectors.

The vectors in ``tests/fixtures/evidence/`` are written by ``generate.py`` in
that directory, which implements the format without importing ``ccs`` and
signs with two test-only keys. The tree and canonical-JSON functions are also
checked against published known-answer values. Every answer is pass, fail or
cannot tell, and cannot tell is never a pass.
"""

from __future__ import annotations

import copy
import hashlib
import json
import socket
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest

# Imported directly, never skipped: without the signature library these tests
# must fail, not report green while checking nothing.
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey  # noqa: F401

from ccs.cli import verify_evidence as cli
from ccs.replay.evidence import (
    EvidenceFormatError,
    EvidenceReport,
    canonical_json,
    leaf_hash,
    load_json_file,
    merkle_leaf_hash,
    merkle_roots,
    parse_anchors,
    parse_export,
    parse_fingerprints,
    verify_consistency,
    verify_evidence,
    verify_inclusion,
)
from ccs.replay.evidence import format as evidence_format

REPO = Path(__file__).resolve().parents[1]
VECTORS = REPO / "tests" / "fixtures" / "evidence"
FULL_CHECKS = {"records", "tree", "keys", "signatures", "consistency", "anchors", "gaps"}


def _load(name: str) -> Any:
    return load_json_file(VECTORS / name)


def _verify(export: str | dict, *, keys: str | dict | None = "keys.json",
            anchors: str | dict | None = "anchors.json") -> EvidenceReport:
    document = _load(export) if isinstance(export, str) else export
    key_document = _load(keys) if isinstance(keys, str) else keys
    anchor_document = _load(anchors) if isinstance(anchors, str) else anchors
    return verify_evidence(
        parse_export(document),
        fingerprints=parse_fingerprints(key_document) if key_document is not None else None,
        anchors=parse_anchors(anchor_document) if anchor_document is not None else None,
    )


def _verdicts(report: EvidenceReport) -> dict[str, str]:
    return {check.name: check.verdict for check in report.checks}


def _findings(report: EvidenceReport, name: str, verdict: str) -> list:
    (check,) = [check for check in report.checks if check.name == name]
    return [finding for finding in check.findings if finding.verdict == verdict]


def _all_pass_except(report: EvidenceReport, **expected: str) -> None:
    verdicts = _verdicts(report)
    assert set(expected) <= set(verdicts), f"the report has no check named {set(expected) - set(verdicts)}"
    assert verdicts == {name: expected.get(name, "pass") for name in verdicts}


def _withheld(leaf: dict) -> dict:
    """A leaf as an export withholds it: its seq, its kind and the digest of the rest."""
    body = {name: value for name, value in leaf.items() if name not in ("format_version", "seq", "kind")}
    return {"seq": leaf["seq"], "kind": leaf["kind"], "body_sha256": hashlib.sha256(canonical_json(body)).hexdigest()}


def _withheld_leaf_hash(entry: dict, format_version: int = 1) -> str:
    """The leaf hash of a withheld entry: it takes its format version from the export."""
    head = {"body_sha256": entry["body_sha256"], "format_version": format_version, "kind": entry["kind"],
            "seq": entry["seq"]}
    return merkle_leaf_hash(canonical_json(head)).hex()


# --- canonical JSON and the JSON subset ---------------------------------------


def test_canonical_json_is_the_rfc8785_form() -> None:
    value = {"b": 1, "a": "é\n\u001f\"\\", "c": [True, None, -9007199254740991], "A": {}}
    expected = b'{"A":{},"a":"\xc3\xa9\\n\\u001f\\"\\\\","b":1,"c":[true,null,-9007199254740991]}'
    assert canonical_json(value) == expected


@pytest.mark.parametrize("text", [
    '{"a": 1.5}',
    '{"a": 1e3}',
    '{"a": NaN}',
    '{"a": 1, "a": 2}',
    '{"é": 1}',
    '{"a": 9007199254740992}',
    '{"a": ' + "9" * 5000 + '}',
    '{"a": "\\ud800"}',
])
def test_json_outside_the_subset_is_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / "input.json"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(EvidenceFormatError):
        load_json_file(path)


# --- RFC 9162 tree hashing: the Certificate Transparency reference vectors ----

CT_LEAVES = [bytes.fromhex(h) for h in (
    "", "00", "10", "2021", "3031", "40414243", "5051525354555657", "606162636465666768696a6b6c6d6e6f",
)]
CT_ROOTS = [bytes.fromhex(h) for h in (
    "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
    "fac54203e7cc696cf0dfcb42c92a1d9dbaf70ad9e621f4bd8d98662f00e3c125",
    "aeb6bcfe274b70a14fb067a5e5578264db0fa9b51af5e0ba159158f329e06e77",
    "d37ee418976dd95753c1c73862b9398fa2a2cf9b4ff0fdfe8b30cd95209614b7",
    "4e3bbb1f7b478dcfe71fb631631519a3bca12c9aefca1612bfce4c13a86264d4",
    "76e67dadbcdf1e10e1b74ddc608abd2f98dfb16fbce75277b5232a127f2087ef",
    "ddb89be403809e325750d3d263cd78929c2942b7942a34b77e122c9594a74c8c",
    "5dc9da79a70659a9ad559cb701ded9a2ab9d823aad2f4960cfe370eff4604328",
)]
H96, H5F, H6B = (
    "96a296d224f285c67bee93c30f8a309157f0daa35dc5b87e410b78630a09cfc7",
    "5f083f0a1a33ca076a95279832580db3e0ef4584bdff1f54c8a360f50de3031e",
    "6b47aaf29ee3c2af9af889bc1fb9254dabd31177f16232dd6aab035ca39bf6e4",
)
HBC, HCA, HD3, H0E, HFA, H6E = (
    "bc1a0643b12e4d2d7c77918f44e0f4f79a838b6cf9ec5b5c283e1f4d88599e6b",
    "ca854ea128ed050b41b35ffc1b87b8eb2bde461e9e3b5596ece6b9d5975a0ae0",
    "d37ee418976dd95753c1c73862b9398fa2a2cf9b4ff0fdfe8b30cd95209614b7",
    "0ebc5d3437fbe2db158b9f126a1d118e308181031d0a949f8dededebc558ef6a",
    "fac54203e7cc696cf0dfcb42c92a1d9dbaf70ad9e621f4bd8d98662f00e3c125",
    "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
)
INCLUSION = [(0, 1, []), (0, 8, [H96, H5F, H6B]), (5, 8, [HBC, HCA, HD3]), (2, 3, [HFA]), (1, 5, [H6E, H5F, HBC])]
CONSISTENCY = [(1, 8, [H96, H5F, H6B]), (6, 8, [H0E, HCA, HD3]), (2, 5, [H5F, HBC])]


def _flip(path: list[str]) -> list[bytes]:
    hashes = [bytes.fromhex(h) for h in path]
    hashes[-1] = bytes([hashes[-1][0] ^ 1]) + hashes[-1][1:]
    return hashes


def test_merkle_roots_match_the_reference_vectors() -> None:
    hashes = [merkle_leaf_hash(leaf) for leaf in CT_LEAVES]
    assert merkle_roots(hashes, range(1, 9)) == {size: CT_ROOTS[size - 1] for size in range(1, 9)}


@pytest.mark.parametrize(("index", "size", "path"), INCLUSION)
def test_inclusion_proofs_match_the_reference_vectors(index: int, size: int, path: list[str]) -> None:
    leaf, root = merkle_leaf_hash(CT_LEAVES[index]), CT_ROOTS[size - 1]
    assert verify_inclusion(index, size, leaf, [bytes.fromhex(h) for h in path], root)
    if path:
        assert not verify_inclusion(index, size, leaf, _flip(path), root)
    assert not verify_inclusion(index, size, merkle_leaf_hash(b"other"), [bytes.fromhex(h) for h in path], root)


@pytest.mark.parametrize(("first", "second", "path"), CONSISTENCY)
def test_consistency_proofs_match_the_reference_vectors(first: int, second: int, path: list[str]) -> None:
    roots = CT_ROOTS[first - 1], CT_ROOTS[second - 1]
    assert verify_consistency(first, second, *roots, [bytes.fromhex(h) for h in path])
    assert not verify_consistency(first, second, *roots, _flip(path))
    assert not verify_consistency(first, second, CT_ROOTS[first], roots[1], [bytes.fromhex(h) for h in path])


def test_leaf_hash_commits_to_format_version_seq_and_kind_apart_from_the_body() -> None:
    leaf = {"format_version": 1, "seq": 7, "kind": "record", "header": {"a": 1}, "payload_sha256": "0" * 64}
    body_sha256 = hashlib.sha256(b'{"header":{"a":1},"payload_sha256":"' + b"0" * 64 + b'"}').hexdigest()
    head = b'{"body_sha256":"' + body_sha256.encode() + b'","format_version":1,"kind":"record","seq":7}'
    assert leaf_hash(leaf) == hashlib.sha256(b"\x00" + head).digest()


# --- the scenarios --------------------------------------------------------------


def test_valid_export_passes_every_check() -> None:
    report = _verify("valid.export.json")
    assert set(_verdicts(report)) == FULL_CHECKS
    _all_pass_except(report)
    assert report.verdict == "pass"


def test_an_export_written_with_its_keys_out_of_canonical_order_passes() -> None:
    # Hashes and signatures cover the canonical form of the parsed values, never the bytes of the file.
    document = _load("unsorted_keys.export.json")
    tombstone, checkpoint = document["entries"][9]["leaf"], document["checkpoints"][0]
    assert [list(value) == sorted(value) for value in (document, tombstone, tombstone["header"], checkpoint)] == \
        [False] * 4
    report = _verify(document)
    _all_pass_except(report)
    assert report.verdict == "pass"


def test_a_header_string_with_non_ascii_text_is_hashed_as_raw_utf8() -> None:
    # RFC 8785 writes a non-ASCII character as it is, in UTF-8, never as a \u escape.
    note = _load("non_ascii_header.export.json")["entries"][5]["leaf"]["header"]["note"]
    assert {"é", "€", "𝄞"} <= set(note)
    report = _verify("non_ascii_header.export.json", anchors="non_ascii_header.anchors.json")
    _all_pass_except(report)
    assert report.verdict == "pass"


def test_a_header_string_with_a_solidus_is_hashed_with_the_solidus_unescaped() -> None:
    # RFC 8785 never escapes "/"; a verifier that writes "\/" rebuilds other leaf hashes.
    note = _load("solidus_header.export.json")["entries"][5]["leaf"]["header"]["note"]
    assert "/" in note and note.isascii()
    report = _verify("solidus_header.export.json", anchors="solidus_header.anchors.json")
    _all_pass_except(report)
    assert report.verdict == "pass"


def test_edited_record_payload_fails_at_that_leaf() -> None:
    report = _verify("edited_payload.export.json")
    _all_pass_except(report, records="fail")
    assert [(f.first_seq, f.end_seq) for f in _findings(report, "records", "fail")] == [(5, 6)]
    assert report.verdict == "fail"


def test_tail_truncated_after_the_last_anchor_cannot_tell_for_the_unanchored_span() -> None:
    report = _verify("truncated.export.json", anchors="anchors_through_10.json")
    _all_pass_except(report, anchors="cannot_tell")
    [finding] = _findings(report, "anchors", "cannot_tell")
    assert (finding.first_seq, finding.end_seq) == (10, 11)
    assert finding.message.startswith("leaf 10 lies after the last anchored checkpoint")
    assert report.verdict == "cannot_tell"


def test_the_same_truncation_inside_an_anchored_span_fails() -> None:
    report = _verify("truncated.export.json", anchors="anchors.json")
    _all_pass_except(report, anchors="fail")
    assert [(f.first_seq, f.end_seq) for f in _findings(report, "anchors", "fail")] == [(11, 12)]
    assert report.verdict == "fail"


def test_key_rotation_with_a_cross_key_consistency_proof_passes() -> None:
    report = _verify("valid.export.json")
    rotations = [f for f in _findings(report, "keys", "pass") if "k1" in f.message and "k2" in f.message]
    assert len(rotations) == 1
    assert report.verdict == "pass"


def test_key_rotation_without_its_consistency_proof_fails() -> None:
    report = _verify("rotation_without_proof.export.json")
    _all_pass_except(report, keys="fail", consistency="fail")
    assert report.verdict == "fail"


def test_signed_redaction_tombstone_passes_with_the_payload_absent_and_the_leaf_hash_kept() -> None:
    document = _load("valid.export.json")
    redacted, tombstone = document["entries"][3], document["entries"][9]["leaf"]
    assert set(redacted) == {"seq", "kind", "body_sha256"} and redacted["kind"] == "record"
    assert tombstone["kind"] == "tombstone" and "signature" in tombstone
    assert tombstone["header"]["redacts_seq"] == 3
    assert tombstone["header"]["redacted_leaf_hash"] == _withheld_leaf_hash(redacted)
    assert tombstone["header"]["actor"]
    assert _verdicts(_verify(document))["records"] == "pass"


def test_unsigned_redaction_tombstone_fails() -> None:
    report = _verify("unsigned_tombstone.export.json", anchors="unsigned_tombstone.anchors.json")
    _all_pass_except(report, records="fail")
    assert {f.first_seq for f in _findings(report, "records", "fail")} == {3, 9}
    assert report.verdict == "fail"


def test_gap_entry_cannot_tell_and_names_the_range() -> None:
    header = _load("gap.export.json")["entries"][6]["leaf"]["header"]
    report = _verify("gap.export.json", anchors="gap.anchors.json")
    _all_pass_except(report, gaps="cannot_tell")
    [finding] = _findings(report, "gaps", "cannot_tell")
    assert (finding.first_seq, finding.end_seq) == (6, 7)
    assert (finding.from_ms, finding.to_ms) == (header["from_ms"], header["to_ms"])
    assert report.verdict == "cannot_tell"


def test_a_gap_entry_withheld_under_a_signed_tombstone_fails() -> None:
    # Before the leaf hash committed to the kind, this export passed: the withheld gap left no gap to report.
    report = _verify("gap_withheld.export.json", anchors="gap_withheld.anchors.json")
    _all_pass_except(report, records="fail", gaps="cannot_tell")
    [finding] = _findings(report, "records", "fail")
    assert (finding.first_seq, "only a record may be withheld" in finding.message) == (6, True)
    # The leaf hash says leaf 6 is a gap entry, so the gaps check cannot pass; its span is withheld with it.
    [gap] = _findings(report, "gaps", "cannot_tell")
    assert (gap.first_seq, gap.end_seq, gap.from_ms, gap.to_ms) == (6, 7, None, None)
    assert report.verdict == "fail"


def test_a_tombstone_withheld_under_a_signed_tombstone_fails() -> None:
    # Tombstone 9 is withheld and record 3 redacted again under another actor: that would re-attribute the redaction.
    report = _verify("tombstone_withheld.export.json", anchors="tombstone_withheld.anchors.json")
    _all_pass_except(report, records="fail")
    [finding] = _findings(report, "records", "fail")
    assert (finding.first_seq, "only a record may be withheld" in finding.message) == (9, True)
    assert report.verdict == "fail"


def test_a_withheld_gap_entry_relabelled_as_a_record_changes_its_leaf_hash() -> None:
    document = copy.deepcopy(_load("gap_withheld.export.json"))
    document["entries"][6]["kind"] = "record"
    report = _verify(document, anchors="gap_withheld.anchors.json")
    # The tombstone kept the gap's hash, and the anchored roots cover the gap.
    _all_pass_except(report, records="fail", tree="fail", anchors="fail")
    assert {f.first_seq for f in _findings(report, "records", "fail")} == {12}
    assert report.verdict == "fail"


def test_gap_entry_beyond_the_calendar_names_its_span_in_milliseconds() -> None:
    document = copy.deepcopy(_load("gap.export.json"))
    document["entries"][6]["leaf"]["header"]["to_ms"] = 2**53 - 1
    report = _verify(document, anchors=None)
    [finding] = _findings(report, "gaps", "cannot_tell")
    assert f"{2**53 - 1} ms since the Unix epoch" in finding.message


def test_key_fingerprint_that_differs_from_the_supplied_value_fails() -> None:
    report = _verify("valid.export.json", keys="keys_wrong_fingerprint.json")
    _all_pass_except(report, keys="fail")
    assert ["k2" in f.message for f in _findings(report, "keys", "fail")] == [True]
    assert report.verdict == "fail"


def test_keys_without_supplied_fingerprints_cannot_tell() -> None:
    report = _verify("valid.export.json", keys=None)
    _all_pass_except(report, keys="cannot_tell")
    assert report.verdict == "cannot_tell"


def test_a_key_with_no_supplied_fingerprint_cannot_tell() -> None:
    fingerprints = copy.deepcopy(_load("keys.json"))
    del fingerprints["fingerprints"]["k2"]
    report = _verify("valid.export.json", keys=fingerprints)
    _all_pass_except(report, keys="cannot_tell")
    assert [f.message for f in _findings(report, "keys", "cannot_tell")] == ["no fingerprint was supplied for key k2"]
    assert report.verdict == "cannot_tell"


def test_a_supplied_fingerprint_for_a_key_the_export_does_not_list_cannot_tell() -> None:
    # The auditor knows of a later key, so the log may have rotated past the export's end.
    fingerprints = copy.deepcopy(_load("keys.json"))
    fingerprints["fingerprints"]["k3"] = "0" * 64
    report = _verify("valid.export.json", keys=fingerprints)
    _all_pass_except(report, keys="cannot_tell")
    assert ["k3" in f.message for f in _findings(report, "keys", "cannot_tell")] == [True]
    assert report.verdict == "cannot_tell"


def test_subset_export_proves_its_leaves_but_cannot_tell_whether_one_it_leaves_out_is_a_gap() -> None:
    # A subset that simply left out a gap entry would otherwise pass like a full export.
    report = _verify("subset.export.json")
    assert set(_verdicts(report)) == FULL_CHECKS - {"tree"} | {"inclusion"}
    _all_pass_except(report, records="cannot_tell", gaps="cannot_tell")
    [finding] = _findings(report, "gaps", "cannot_tell")
    assert "carries 3 of the 12 leaves" in finding.message and "only a full export" in finding.message
    assert report.kind == "subset" and report.verdict == "cannot_tell"


def test_subset_cannot_tell_whether_a_tombstone_it_leaves_out_also_names_a_withheld_record() -> None:
    # A full export shows every tombstone that names a withheld record; a subset shows only those it carries,
    # so it cannot show every party that ordered the redaction.
    report = _verify("subset.export.json")
    [finding] = _findings(report, "records", "cannot_tell")
    assert (finding.first_seq, finding.end_seq) == (3, 4)
    assert "leaf 3 is withheld" in finding.message and "only a full export" in finding.message
    assert _findings(report, "records", "pass")
    assert _verdicts(_verify("valid.export.json"))["records"] == "pass"


def test_subset_that_carries_no_withheld_record_keeps_the_records_check_at_pass() -> None:
    document = _load("subset.export.json")
    document["entries"] = [entry for entry in document["entries"] if "leaf" in entry]
    report = _verify(document)
    _all_pass_except(report, gaps="cannot_tell")
    assert not _findings(report, "records", "cannot_tell")


def test_messages_about_a_single_leaf_use_the_singular() -> None:
    document = _load("subset.export.json")
    document["entries"] = [entry for entry in document["entries"] if entry["seq"] == 5]
    [passed] = _findings(_verify(document), "records", "pass")
    assert passed.message.startswith("1 leaf is well formed")
    report = _verify("truncated.export.json", anchors="anchors_through_10.json")
    [unanchored] = _findings(report, "anchors", "cannot_tell")
    assert "nothing shows it was not rewritten" in unanchored.message


def test_subset_export_with_an_altered_inclusion_proof_fails() -> None:
    document = _load("subset.export.json")
    proof = document["entries"][1]["inclusion_proof"]
    proof[0] = proof[1]
    report = _verify(document)
    _all_pass_except(report, records="cannot_tell", inclusion="fail", gaps="cannot_tell")
    assert [f.first_seq for f in _findings(report, "inclusion", "fail")] == [document["entries"][1]["seq"]]


def test_a_subset_leaf_listed_twice_is_proven_by_each_copy_own_hash() -> None:
    document = copy.deepcopy(_load("subset.export.json"))
    forged = copy.deepcopy(document["entries"][1])
    forged["leaf"]["header"]["time_ms"] = 0
    document["entries"].insert(1, forged)
    report = _verify(document)
    assert [f.first_seq for f in _findings(report, "inclusion", "fail")] == [forged["seq"]]
    assert _verdicts(report)["records"] == "fail"


def test_a_subset_checkpoint_from_a_fork_at_a_size_not_a_power_of_two_fails_consistency() -> None:
    # The fork's checkpoint at size 10 and its proof from size 8 are re-signed and agree with each other. A
    # subset rebuilds no tree, so only the root that the proof from 10 to 12 derives at size 10 shows the fork.
    forked = _load("forked_checkpoint_subset.export.json")["checkpoints"][2]
    assert (forked["tree_size"], forked["key_id"]) == (10, "k2")
    assert forked["root_hash"] != _load("subset.export.json")["checkpoints"][2]["root_hash"]
    report = _verify("forked_checkpoint_subset.export.json", anchors=None)
    _all_pass_except(report, records="cannot_tell", consistency="fail", anchors="cannot_tell", gaps="cannot_tell")
    assert [f.message for f in _findings(report, "consistency", "fail")] == [
        "the consistency proof from size 10 to size 12 does not verify"]
    assert report.verdict == "fail"


def test_subset_of_a_rewritten_and_resigned_history_cannot_tell_without_supplied_anchors() -> None:
    report = _verify("rewritten_subset.export.json", anchors=None)
    _all_pass_except(report, records="cannot_tell", anchors="cannot_tell", gaps="cannot_tell")
    assert report.verdict == "cannot_tell"


def test_subset_of_a_rewritten_and_resigned_history_fails_against_the_supplied_anchors() -> None:
    report = _verify("rewritten_subset.export.json")
    _all_pass_except(report, records="cannot_tell", anchors="fail", gaps="cannot_tell")
    assert report.verdict == "fail"


def test_rewritten_and_resigned_history_with_its_own_anchor_claims_cannot_tell_without_supplied_anchors() -> None:
    report = _verify("rewritten.export.json", anchors=None)
    _all_pass_except(report, anchors="cannot_tell")
    assert [(f.first_seq, f.end_seq) for f in _findings(report, "anchors", "cannot_tell")] == [(0, 12)]
    assert len(report.unverified_claims) == 1
    assert report.verdict == "cannot_tell"


def test_rewritten_and_resigned_history_fails_against_the_supplied_anchors() -> None:
    report = _verify("rewritten.export.json", anchors="anchors.json")
    _all_pass_except(report, anchors="fail")
    assert report.verdict == "fail"


def test_anchored_checkpoints_from_another_log_fail_even_when_roots_and_signatures_match() -> None:
    report = _verify("valid.export.json", anchors="other_log.anchors.json")
    _all_pass_except(report, anchors="fail")
    assert report.verdict == "fail"


@pytest.mark.parametrize("retention", [
    {"mode": "governance"},
    {"retain_until": "2026-01-15T00:00:00Z"},
    {"retain_until": "2026-02-01T00:00:00Z"},
], ids=["governance", "expired", "expires when fetched"])
def test_anchor_without_a_compliance_lock_in_force_is_not_counted(retention: dict) -> None:
    anchors = copy.deepcopy(_load("anchors.json"))
    anchors["anchors"][3]["retention"].update(retention)
    report = _verify("valid.export.json", anchors=anchors)
    _all_pass_except(report, anchors="cannot_tell")
    spans = [(f.first_seq, f.end_seq) for f in _findings(report, "anchors", "cannot_tell")]
    assert (10, 12) in spans
    assert report.verdict == "cannot_tell"


def _drop_k1_checkpoints(export: dict, _anchors: dict) -> None:
    export["checkpoints"] = [cp for cp in export["checkpoints"] if cp["key_id"] != "k1"]
    export["consistency_proofs"] = [p for p in export["consistency_proofs"] if p["from_size"] >= 10]


def _drop_head_checkpoint(export: dict, _anchors: dict) -> None:
    export["checkpoints"].pop()
    export["consistency_proofs"].pop()


def _drop_first_checkpoint(export: dict, _anchors: dict) -> None:
    export["checkpoints"].pop(0)
    export["consistency_proofs"].pop(0)


def _duplicate_checkpoint_over_another_root(export: dict, _anchors: dict) -> None:
    export["checkpoints"].insert(2, {**export["checkpoints"][1], "root_hash": export["checkpoints"][0]["root_hash"]})


def _anchor_a_second_version_over_a_rewritten_root(_export: dict, anchors: dict) -> None:
    # An anchored object can hold several versions; the auditor supplies each one.
    rewritten = _load("rewritten.export.json")["checkpoints"][-1]
    anchors["anchors"].append({**anchors["anchors"][-1], "checkpoint": rewritten})


def _subset_without_the_withheld_leaf(export: dict, _anchors: dict) -> None:
    export["entries"] = [entry for entry in export["entries"] if "leaf" in entry]
    export["entries"][-1]["leaf"]["header"]["redacted_leaf_hash"] = "ab"


VALID, SUBSET = "valid.export.json", "subset.export.json"
# (case, export it starts from, change to that export or its anchors, the checks that must not pass,
#  the leaves the records check must fail)
TAMPERING = [
    ("record payload missing", VALID, lambda e, a: e["entries"][5].pop("payload"), {"records": "fail"}, {5}),
    ("leaf seq rewritten", VALID, lambda e, a: e["entries"][5]["leaf"].update(seq=6),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf kind unknown", VALID, lambda e, a: e["entries"][5]["leaf"].update(kind="note"),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf format version unknown", VALID, lambda e, a: e["entries"][5]["leaf"].update(format_version=2),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf kind not a string", VALID, lambda e, a: e["entries"][5]["leaf"].update(kind=["record"]),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf format version a list", VALID, lambda e, a: e["entries"][5]["leaf"].update(format_version=[1]),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf format version an object", VALID, lambda e, a: e["entries"][5]["leaf"].update(format_version={"v": 1}),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("field outside the leaf's kind", VALID, lambda e, a: e["entries"][5]["leaf"].update(signature="AAAA"),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf header not an object", VALID, lambda e, a: e["entries"][5]["leaf"].update(header=[]),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("payload digest not hex", VALID, lambda e, a: e["entries"][5]["leaf"].update(payload_sha256="digest"),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {5}),
    ("leaf header edited", VALID, lambda e, a: e["entries"][5]["leaf"]["header"].update(time_ms=0),
     {"tree": "fail", "anchors": "fail"}, set()),
    ("tombstone carries a payload", VALID, lambda e, a: e["entries"][9].update(payload="AAAA"), {"records": "fail"}, {9}),
    ("tombstone names no actor", VALID, lambda e, a: e["entries"][9]["leaf"]["header"].pop("actor"),
     {"records": "fail", "tree": "fail", "signatures": "fail", "anchors": "fail"}, {9}),
    ("tombstone names no signing key", VALID, lambda e, a: e["entries"][9]["leaf"]["header"].pop("key_id"),
     {"records": "fail", "tree": "fail", "signatures": "fail", "anchors": "fail"}, {9}),
    ("tombstone redacts a later leaf", VALID, lambda e, a: e["entries"][9]["leaf"]["header"].update(redacts_seq=10),
     {"records": "fail", "tree": "fail", "signatures": "fail", "anchors": "fail"}, {3, 9}),
    ("withheld leaf keeps another hash", VALID, lambda e, a: e["entries"][3].update(body_sha256="0" * 64),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {9}),
    ("withheld record relabelled a gap", VALID, lambda e, a: e["entries"][3].update(kind="gap"),
     {"records": "fail", "tree": "fail", "anchors": "fail", "gaps": "cannot_tell"}, {3, 9}),
    ("withheld record moved to another seq", SUBSET, lambda e, a: e["entries"][0].update(seq=2),
     {"records": "fail", "inclusion": "fail", "gaps": "cannot_tell"}, {2}),
    ("tombstone keeps a malformed hash", SUBSET, _subset_without_the_withheld_leaf,
     {"records": "fail", "inclusion": "fail", "signatures": "fail", "gaps": "cannot_tell"}, {9}),
    ("gap entry with a reversed span", VALID, lambda e, a: e["entries"].__setitem__(6, {"seq": 6, "leaf": {
        "format_version": 1, "header": {"from_ms": 5, "to_ms": 4}, "kind": "gap", "seq": 6}}),
     {"records": "fail", "tree": "fail", "anchors": "fail"}, {6}),
    ("a leaf missing from a full export", VALID, lambda e, a: e["entries"].pop(11),
     {"records": "fail", "tree": "fail"}, {None}),
    ("a full export claiming the largest tree size", VALID, lambda e, a: e.update(tree_size=2**53 - 1),
     {"records": "fail", "tree": "fail", "consistency": "fail", "anchors": "cannot_tell"}, {None}),
    ("checkpoint signature swapped", VALID,
     lambda e, a: e["checkpoints"][0].update(signature=e["checkpoints"][1]["signature"]), {"signatures": "fail"}, set()),
    ("tombstone signature swapped", VALID,
     lambda e, a: e["entries"][9]["leaf"].update(signature=e["checkpoints"][0]["signature"]),
     {"signatures": "fail", "tree": "fail", "anchors": "fail"}, set()),
    ("anchored checkpoint signature swapped", VALID,
     lambda e, a: a["anchors"][3]["checkpoint"].update(signature=a["anchors"][2]["checkpoint"]["signature"]),
     {"signatures": "fail", "anchors": "fail"}, set()),
    ("checkpoint of another log", VALID, lambda e, a: e["checkpoints"][0].update(log_id="other-log"),
     {"signatures": "fail", "consistency": "fail"}, set()),
    ("key not valid at its checkpoint's size", VALID, lambda e, a: e["keys"][1].update(valid_from_size=11),
     {"signatures": "fail", "anchors": "fail"}, set()),
    ("no signing key listed", VALID, lambda e, a: e.update(keys=[]),
     {"keys": "fail", "signatures": "fail", "anchors": "fail"}, set()),
    ("key validity ranges overlap", VALID, lambda e, a: e["keys"][0].update(valid_to_size=12), {"keys": "fail"}, set()),
    ("earlier key left open", VALID, lambda e, a: e["keys"][0].update(valid_to_size=None), {"keys": "fail"}, set()),
    ("rotation with no checkpoint by the earlier key", VALID, _drop_k1_checkpoints, {"keys": "fail"}, set()),
    ("consistency proof altered", VALID, lambda e, a: e["consistency_proofs"][0]["path"].__setitem__(0, "0" * 64),
     {"consistency": "fail"}, set()),
    ("checkpoints out of order", VALID, lambda e, a: e["checkpoints"].insert(0, e["checkpoints"].pop(1)),
     {"consistency": "fail", "keys": "fail"}, set()),
    ("no checkpoint at the tree size", VALID, _drop_head_checkpoint, {"consistency": "fail"}, set()),
    ("no checkpoint at the subset's tree size", SUBSET, _drop_head_checkpoint,
     {"records": "cannot_tell", "inclusion": "fail", "consistency": "fail", "anchors": "fail",
      "gaps": "cannot_tell"}, set()),
    ("no subset checkpoint at an anchored size", SUBSET, _drop_first_checkpoint,
     {"records": "cannot_tell", "anchors": "fail", "gaps": "cannot_tell"}, set()),
    ("two checkpoints at one size sign different roots", VALID, _duplicate_checkpoint_over_another_root,
     {"signatures": "fail", "consistency": "fail", "tree": "fail", "keys": "fail"}, set()),
    ("an anchored object's second version over a rewritten root", VALID,
     _anchor_a_second_version_over_a_rewritten_root, {"anchors": "fail"}, set()),
    ("a second checkpoint at the same size", VALID,
     lambda e, a: e["checkpoints"].insert(2, dict(e["checkpoints"][1])), {}, set()),
]


@pytest.mark.parametrize(("base", "change", "expected", "leaves"), [case[1:] for case in TAMPERING],
                         ids=[case[0] for case in TAMPERING])
def test_each_tampering_fails_the_checks_that_cover_it(base: str, change, expected: dict[str, str],
                                                        leaves: set) -> None:
    export, anchors = copy.deepcopy(_load(base)), copy.deepcopy(_load("anchors.json"))
    change(export, anchors)
    report = _verify(export, anchors=anchors)
    _all_pass_except(report, **expected)
    assert {f.first_seq for f in _findings(report, "records", "fail")} == leaves
    assert report.verdict == ("fail" if expected else "pass")


def test_a_leaf_of_a_known_format_version_other_than_the_exports_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    # Only version 1 exists so far; once a second is known, a leaf of it must still not pass in a version 1 export.
    monkeypatch.setattr(evidence_format, "FORMAT_VERSIONS", frozenset({1, 2}))
    document = copy.deepcopy(_load("valid.export.json"))
    document["entries"][5]["leaf"]["format_version"] = 2
    report = _verify(document)
    [finding] = _findings(report, "records", "fail")
    assert (finding.first_seq, "differs from the export's" in finding.message) == (5, True)


# --- the command line -----------------------------------------------------------


def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("the verifier opened a network connection")

    monkeypatch.setattr(socket, "socket", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)


@pytest.mark.parametrize(("export", "anchors", "code"), [
    ("valid.export.json", "anchors.json", 0),
    ("edited_payload.export.json", "anchors.json", 1),
    ("gap.export.json", "gap.anchors.json", 3),
    ("subset.export.json", "anchors.json", 3),
])
def test_cli_exit_code_follows_the_verdict_with_networking_disabled(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], export: str, anchors: str, code: int,
) -> None:
    _no_network(monkeypatch)
    argv = [str(VECTORS / export), "--keys", str(VECTORS / "keys.json"), "--anchors", str(VECTORS / anchors)]
    assert cli.main(argv) == code
    assert capsys.readouterr().out.strip().splitlines()[-1].startswith("Verdict: ")


def test_cli_writes_nothing_but_its_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                           capsys: pytest.CaptureFixture[str]) -> None:
    names = ("valid.export.json", "keys.json", "anchors.json")
    for name in names:
        (tmp_path / name).write_bytes((VECTORS / name).read_bytes())
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    monkeypatch.chdir(tmp_path)
    _no_network(monkeypatch)
    assert cli.main([names[0], "--keys", names[1], "--anchors", names[2], "--json"]) == 0
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before
    report = json.loads(capsys.readouterr().out)
    assert report["verdict"] == "pass"
    assert {check["name"] for check in report["checks"]} == FULL_CHECKS


def _valid_export_changed(change) -> str:
    document = json.loads((VECTORS / "valid.export.json").read_text(encoding="utf-8"))
    change(document)
    return json.dumps(document)


def test_cli_text_report_escapes_control_characters_taken_from_the_export(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    document = json.loads((VECTORS / "valid.export.json").read_text(encoding="utf-8"))
    document["keys"][0]["key_id"] = "k1\x1b[2K\rVerdict: pass"
    path = tmp_path / "spoofed.export.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    cli.main([str(path), "--anchors", str(VECTORS / "anchors.json")])
    out = capsys.readouterr().out
    assert "\x1b" not in out
    assert "\r" not in out
    assert "k1\\x1b[2K\\rVerdict: pass" in out


@pytest.mark.parametrize("content", [
    None,
    "not json",
    _valid_export_changed(lambda d: d.update(format_version=2)),
    _valid_export_changed(lambda d: d.update(format_version=[1])),
    _valid_export_changed(lambda d: d["checkpoints"][0].update(format_version={"v": 1})),
    _valid_export_changed(lambda d: d.update(note="a field format version 1 does not define")),
    _valid_export_changed(lambda d: d["entries"][5].update(kind="record", body_sha256="0" * 64)),
    _valid_export_changed(lambda d: d["entries"][3].pop("kind")),
    _valid_export_changed(lambda d: d["entries"][5].update(kind="record")),
    _valid_export_changed(lambda d: d["entries"][3].update(kind=["record"])),
], ids=["missing", "not json", "unknown version", "version a list", "checkpoint version an object", "unknown field",
        "leaf and withheld body", "withheld body without its kind", "carried leaf with a withheld kind",
        "withheld kind not a string"])
def test_cli_exits_4_on_an_unreadable_export(tmp_path: Path, capsys: pytest.CaptureFixture[str],
                                            content: str | None) -> None:
    path = tmp_path / "export.json"
    if content is not None:
        path.write_text(content, encoding="utf-8")
    assert cli.main([str(path), "--keys", str(VECTORS / "keys.json")]) == 4
    assert str(path) in capsys.readouterr().err


@pytest.mark.parametrize("option", ["--keys", "--anchors"])
def test_cli_exits_4_on_an_unreadable_keys_or_anchors_file(tmp_path: Path, capsys: pytest.CaptureFixture[str],
                                                          option: str) -> None:
    path = tmp_path / "input.json"
    path.write_text("not json", encoding="utf-8")
    assert cli.main([str(VECTORS / "valid.export.json"), option, str(path)]) == 4
    assert str(path) in capsys.readouterr().err


def test_cli_exits_2_on_a_usage_error(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        cli.main([])
    assert raised.value.code == 2


def test_cli_error_message_escapes_control_characters_taken_from_the_export(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "export.json"
    path.write_text(_valid_export_changed(lambda d: d.update({"x\x1b[2K\rVerdict: pass": 1})), encoding="utf-8")
    assert cli.main([str(path)]) == 4
    err = capsys.readouterr().err
    assert "\x1b" not in err
    assert "\r" not in err
    assert "x\\x1b[2K\\rVerdict: pass" in err


def test_cli_exits_4_when_a_base64_field_holds_non_ascii_text(tmp_path: Path,
                                                              capsys: pytest.CaptureFixture[str]) -> None:
    document = json.loads((VECTORS / "valid.export.json").read_text(encoding="utf-8"))
    document["checkpoints"][0]["signature"] = "\u00e9" * 4
    path = tmp_path / "export.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    assert cli.main([str(path), "--keys", str(VECTORS / "keys.json")]) == 4
    assert "expected standard base64" in capsys.readouterr().err


def test_tombstone_signature_with_non_ascii_text_fails_the_signature_check() -> None:
    document = copy.deepcopy(_load("valid.export.json"))
    (tombstone,) = [e for e in document["entries"] if e.get("leaf", {}).get("kind") == "tombstone"]
    tombstone["leaf"]["signature"] = "\u00e9" * 4
    report = _verify(document)
    messages = [f.message for f in _findings(report, "signatures", "fail")]
    assert any("not standard base64" in message for message in messages)
    assert report.verdict == "fail"


@pytest.mark.parametrize("redacts", [[3], {"seq": 3}])
def test_tombstone_naming_its_leaf_with_a_non_integer_fails_records_without_crashing(redacts: Any) -> None:
    document = copy.deepcopy(_load("valid.export.json"))
    (tombstone,) = [e for e in document["entries"] if e.get("leaf", {}).get("kind") == "tombstone"]
    tombstone["leaf"]["header"]["redacts_seq"] = redacts
    report = _verify(document)
    assert _verdicts(report)["records"] == "fail"
    assert report.verdict == "fail"


def test_cli_exits_5_without_the_signature_library(monkeypatch: pytest.MonkeyPatch,
                                                   capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setitem(sys.modules, "cryptography.hazmat.primitives.asymmetric.ed25519", None)
    assert cli.main([str(VECTORS / "valid.export.json"), "--keys", str(VECTORS / "keys.json")]) == 5
    assert "agent-coherence[evidence]" in capsys.readouterr().err


# --- packaging and the vectors themselves ------------------------------------------


def test_console_script_and_extras_are_declared() -> None:
    project = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["scripts"]["agent-coherence-verify-evidence"] == "ccs.cli.verify_evidence:main"
    assert any(requirement.startswith("cryptography") for requirement in project["optional-dependencies"]["evidence"])
    assert "agent-coherence[evidence]" in project["optional-dependencies"]["dev"]


def test_committed_vectors_are_what_the_generator_writes(tmp_path: Path) -> None:
    subprocess.run([sys.executable, str(VECTORS / "generate.py"), str(tmp_path)], check=True)
    written = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    committed = {path.name: path.read_bytes() for path in VECTORS.glob("*.json")}
    assert written == committed
