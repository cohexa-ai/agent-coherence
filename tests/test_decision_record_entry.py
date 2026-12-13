# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
from functools import partial
from uuid import UUID

import pytest

import ccs
from ccs.core import decision_record as dr
from ccs.core.basis import BASIS_MAX_MEMBERS, EffectBasisMember

RAW_KEY, RAW_PATH, RAW_TARGET = "refunds/order-4471", "tasks/approvals.md", "tasks/approvals-summary.md"
RAW_PAYLOAD, RAW_EVIDENCE = "refund 120.00 EUR to order 4471", "provider receipt rcpt-9-a"
CALLER = UUID("6f1c2d3e-4b5a-4c6d-8e7f-9a0b1c2d3e4f")
COMMON = {"format", "seq", "prev_digest", "instance_id", "kind", "verdict", "reason", "recorded_at_ms"}


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()


def _canonical(fields: dict) -> str:
    return json.dumps(fields, sort_keys=True, separators=(",", ":"))


_member = partial(EffectBasisMember, RAW_PATH, 3)
_begin = partial(dr.EffectBeginDraft, caller=CALLER, key_sha256=_sha(RAW_KEY), stated_at=1.7e9,
                 payload_digest=_sha(RAW_PAYLOAD), basis_digest=_sha("basis"), basis=(_member(),))
_settle = partial(dr.EffectSettleDraft, caller=CALLER, key_sha256=_sha(RAW_KEY), stated_at=1.7e9,
                  settled_as="confirmed", evidence_digest=_sha(RAW_EVIDENCE), reconciler_named=False)
_commit = partial(dr.BasisCommitDraft, caller=CALLER, members=((RAW_PATH, 3),), target_name=RAW_TARGET,
                  expected_version=7, committed_version=8)


def _chain(*drafts: object) -> list[dr.DecisionEntry]:
    entries: list[dr.DecisionEntry] = []
    for draft in drafts:
        head = entries[-1] if entries else None
        entries.append(dr.chain_entry(draft, head, instance_id="store-1", recorded_at_ms=1_700_000_000_000))
    return entries


@pytest.mark.parametrize(("seconds", "millis"), [
    *((seconds, None) for seconds in (1e13, -1e13, 1.7e308, -1.7e308, math.nan, math.inf, -math.inf)),
    *((sign * 9_007_199_254_741, None) for sign in (1, -1)),
    (1.7e9, 1_700_000_000_000), (0.0, 0),
    *((sign * 9_007_199_254_740, sign * 9_007_199_254_740_000) for sign in (1, -1)),
])
def test_a_stated_time_is_exact_milliseconds_inside_the_bound_and_null_outside(seconds: float, millis) -> None:
    assert dr._ms_or_none(seconds) == millis
    (entry,) = _chain(_settle(stated_at=seconds))
    assert entry.fields()["stated_at_ms"] == millis


def test_versions_and_generations_past_two_to_the_53_encode_exactly() -> None:
    begin = _begin(basis=(EffectBasisMember(RAW_PATH, 2**60, owner_generation=2**60),))
    first, second = _chain(begin, _commit(expected_version=2**63 - 2, committed_version=2**63 - 1))
    assert first.fields()["members"][0]["version"] == first.fields()["members"][0]["owner_generation"] == 2**60
    assert second.fields()["target"]["committed_version"] == 2**63 - 1
    assert str(2**63 - 1) in dr.encode(second)


def test_the_encoding_is_canonical_ascii_only_and_digests_every_field_but_the_digest() -> None:
    entry = dr.chain_entry(_settle(), None, instance_id="magasin-é", recorded_at_ms=1)
    fields, line = entry.fields(), json.loads(dr.encode(entry))
    assert entry.body == _canonical(fields) and fields["instance_id"] == "magasin-é"
    assert entry.body.isascii() and dr.encode(entry).isascii()
    reordered = dataclasses.replace(entry, body=json.dumps(dict(reversed(list(fields.items())))))
    assert dr.encode(reordered) == dr.encode(entry)
    assert "digest" not in fields and line.pop("digest") == entry.digest == _sha(entry.body)
    assert _canonical(line) == entry.body


@pytest.mark.parametrize(("draft", "verdict", "extra"), [
        (_begin(), "admitted", {"caller", "key_sha256", "stated_at_ms", "payload_digest", "basis_digest", "members", "stale"}),
        (_settle(), "settled", {"caller", "key_sha256", "stated_at_ms", "settled_as", "evidence_digest", "reconciler_named"}),
        (_commit(), "committed", {"caller", "members", "target"}),
        (dr.RecordBracketDraft(dr.KIND_RECORD_ON), None, {"library_version"}),
        (dr.RecordBracketDraft(dr.KIND_RECORD_OFF), None, {"library_version"}),
])
def test_each_kind_carries_exactly_its_fields_and_no_raw_content(draft, verdict, extra) -> None:
    (entry,) = _chain(draft)
    assert set(entry.fields()) == COMMON | extra
    assert (entry.fields()["kind"], entry.fields()["verdict"]) == (draft.kind, verdict)
    assert entry.fields().get("library_version", ccs.__version__) == ccs.__version__
    for raw in (RAW_KEY, RAW_PATH, RAW_TARGET, RAW_PAYLOAD, RAW_EVIDENCE):
        assert raw not in dr.encode(entry)


def test_members_hash_their_names_and_keep_what_was_compared() -> None:
    undecodable = "caf\udce9.md"
    begin, commit = _chain(_begin(basis=(_member(), EffectBasisMember(undecodable, 1))), _commit())
    member = {"path_sha256": _sha(RAW_PATH), "version": 3, "owner_generation": None, "registration": None}
    assert begin.fields()["members"][0] == {**member, "name_kind": "file"}
    assert begin.fields()["members"][1]["path_sha256"] == _sha(undecodable)
    assert commit.fields()["members"] == [{**member, "name_kind": None}]
    assert commit.fields()["target"]["path_sha256"] == _sha(RAW_TARGET)
    compared = tuple((f"f{index}.md", 1) for index in range(BASIS_MAX_MEMBERS + 1))
    assert len(_chain(_commit(members=compared))[0].fields()["members"]) == BASIS_MAX_MEMBERS + 1


def test_each_field_records_the_value_it_was_given() -> None:
    begin, settle, commit = (entry.fields() for entry in _chain(_begin(), _settle(reconciler_named=True), _commit()))
    assert begin["caller"] == settle["caller"] == commit["caller"] == str(CALLER)
    assert begin["key_sha256"] == settle["key_sha256"] == _sha(RAW_KEY)
    assert (begin["payload_digest"], begin["basis_digest"]) == (_sha(RAW_PAYLOAD), _sha("basis"))
    assert (settle["settled_as"], settle["reconciler_named"]) == ("confirmed", True)
    assert settle["evidence_digest"] == _sha(RAW_EVIDENCE)
    assert (commit["target"]["expected_version"], commit["target"]["committed_version"]) == (7, 8)


def test_a_stale_refusal_names_its_stale_members_by_position() -> None:
    first, second, third = _member(), EffectBasisMember("b.md", 1), EffectBasisMember("c.md", 1)
    draft = _begin(basis=(first, second, third), refusal="effect_basis_stale", stale_members=(first, third))
    (entry,) = _chain(draft)
    assert [entry.fields()[name] for name in ("verdict", "reason", "stale")] == ["refused", "effect_basis_stale", [0, 2]]


@pytest.mark.parametrize("build", [
        lambda: _begin(key_sha256=RAW_KEY),
        lambda: _begin(payload_digest=RAW_PAYLOAD),
        lambda: _begin(basis_digest="B" * 64),
        lambda: _begin(basis=tuple(EffectBasisMember(f"f{index}.md", 1) for index in range(BASIS_MAX_MEMBERS + 1))),
        lambda: _settle(key_sha256=RAW_KEY),
        lambda: _settle(evidence_digest=RAW_EVIDENCE),
        lambda: dr.RecordBracketDraft("effect_begin"),
])
def test_a_draft_that_would_record_raw_content_or_too_many_members_is_refused(build) -> None:
    with pytest.raises(ValueError):
        build()


def test_an_intact_chain_has_no_break_from_genesis_or_from_a_known_digest() -> None:
    entries = _chain(_begin(), _settle(), _commit(), dr.RecordBracketDraft(dr.KIND_RECORD_OFF))
    assert [entry.fields()["seq"] for entry in entries] == [1, 2, 3, 4]
    assert entries[0].fields()["prev_digest"] == dr.GENESIS_DIGEST == "0" * 64
    assert dr.chain_breaks(entries, dr.GENESIS_DIGEST) == dr.chain_breaks(entries[2:], entries[1].digest) == ()
    assert dr.chain_breaks(entries[2:], None) == ()


def test_a_replaced_entry_a_missing_number_and_a_wrong_start_are_breaks() -> None:
    first, second, third = _chain(_begin(), _settle(), _commit())
    replaced = dataclasses.replace(second, body=_canonical(second.fields() | {"settled_as": "rejected"}))
    forged_body = _canonical(first.fields() | {"prev_digest": "1" * 64})
    forged = dr.DecisionEntry(body=forged_body, digest=_sha(forged_body))
    assert dr.chain_breaks([first, replaced, third], dr.GENESIS_DIGEST) == (dr.ChainBreak(2, dr.BREAK_DIGEST),)
    gap = (dr.ChainBreak(3, dr.BREAK_LINK), dr.ChainBreak(3, dr.BREAK_SEQ_GAP))
    assert dr.chain_breaks([first, third], dr.GENESIS_DIGEST) == gap
    assert dr.chain_breaks([forged], dr.GENESIS_DIGEST) == (dr.ChainBreak(1, dr.BREAK_GENESIS),)
    assert dr.chain_breaks([second, third], dr.GENESIS_DIGEST) == (dr.ChainBreak(2, dr.BREAK_LINK),)
    assert dr.chain_breaks([first, second], second.digest) == (dr.ChainBreak(1, dr.BREAK_LINK),)
