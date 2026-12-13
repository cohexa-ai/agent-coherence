# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The decision record's entry: one content-free, chained entry per decision.

Builds, encodes and chains entries; reads and writes no store. Keys and paths
appear only as SHA-256 digests. The chain shows a store is not the history a
reader already saw, but it is not tamper evidence: whoever can write the store
can write a consistent chain.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, ClassVar
from uuid import UUID

import ccs

from .basis import BASIS_MAX_MEMBERS, EffectBasisMember
from .substrate import SHA256_HEX_RE

DECISION_RECORD_FORMAT = "ccs.decision_record.v1"
GENESIS_DIGEST = "0" * 64

KIND_EFFECT_BEGIN = "effect_begin"
KIND_EFFECT_SETTLE = "effect_settle"
KIND_BASIS_COMMIT = "basis_commit"
KIND_RECORD_ON = "record_on"
KIND_RECORD_OFF = "record_off"

VERDICT_ADMITTED = "admitted"
VERDICT_SETTLED = "settled"
VERDICT_COMMITTED = "committed"
VERDICT_REFUSED = "refused"

BREAK_DIGEST = "digest_mismatch"
BREAK_GENESIS = "not_genesis"
BREAK_LINK = "prev_digest_mismatch"
BREAK_SEQ_GAP = "seq_gap"

# The largest integer a double holds exactly: a stated time past it is recorded
# as null rather than as a value some readers would round.
_MAX_EXACT_MS = 2**53 - 1


def _ms_or_none(seconds: float) -> int | None:
    """Epoch seconds as whole milliseconds, or ``None`` when not finite or past
    plus or minus ``2**53 - 1``. Never raises: it runs inside the decision's transaction."""
    scaled = seconds * 1000
    if not math.isfinite(scaled):
        return None
    millis = round(scaled)
    return millis if abs(millis) <= _MAX_EXACT_MS else None


def _sha256_hex(text: str) -> str:
    # A path decoded from undecodable bytes holds a lone surrogate; surrogatepass
    # digests it instead of raising inside the decision's transaction.
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()


def _canonical(fields: dict[str, Any]) -> str:
    # As effect_basis_text encodes: ASCII only, and exact for integers up to 2**63 - 1.
    return json.dumps(fields, sort_keys=True, separators=(",", ":"))


def _require_digests(draft: object, *names: str) -> None:
    for name in names:
        value = getattr(draft, name)
        if not isinstance(value, str) or SHA256_HEX_RE.match(value) is None:
            raise ValueError(f"{name} must be a SHA-256 hex digest, never the value itself")

_TOO_MANY_MEMBERS = f"a basis names at most {BASIS_MAX_MEMBERS} members"


@dataclass(frozen=True, kw_only=True)
class EffectBeginDraft:
    """An effect begin as decided, admitted when ``refusal`` is ``None``. A
    stale-basis refusal's members are recorded by their positions in ``basis``."""

    kind: ClassVar[str] = KIND_EFFECT_BEGIN
    win: ClassVar[str] = VERDICT_ADMITTED
    caller: UUID  # the owner the begin named
    key_sha256: str
    stated_at: float
    payload_digest: str
    basis_digest: str
    basis: tuple[EffectBasisMember, ...]
    refusal: str | None = None
    stale_members: tuple[EffectBasisMember, ...] = ()

    def __post_init__(self) -> None:
        _require_digests(self, "key_sha256", "payload_digest", "basis_digest")
        if len(self.basis) > BASIS_MAX_MEMBERS:
            raise ValueError(_TOO_MANY_MEMBERS)

    def details(self) -> dict[str, Any]:
        members = [
            {"path_sha256": _sha256_hex(member.path), "version": member.version,
             "owner_generation": member.owner_generation, "registration": member.registration,
             "name_kind": member.name_kind}
            for member in self.basis
        ]
        stale = [index for index, member in enumerate(self.basis) if member in self.stale_members]
        return {"caller": str(self.caller), "key_sha256": self.key_sha256,
                "stated_at_ms": _ms_or_none(self.stated_at), "payload_digest": self.payload_digest,
                "basis_digest": self.basis_digest, "members": members, "stale": stale}


@dataclass(frozen=True, kw_only=True)
class EffectSettleDraft:
    """An effect settle as decided, settled when ``refusal`` is ``None``. The
    evidence is seen only as the digest the settler computed over it."""

    kind: ClassVar[str] = KIND_EFFECT_SETTLE
    win: ClassVar[str] = VERDICT_SETTLED
    caller: UUID  # the settler as given
    key_sha256: str
    stated_at: float
    settled_as: str
    evidence_digest: str
    reconciler_named: bool
    refusal: str | None = None

    def __post_init__(self) -> None:
        _require_digests(self, "key_sha256", "evidence_digest")

    def details(self) -> dict[str, Any]:
        return {"caller": str(self.caller), "key_sha256": self.key_sha256,
                "stated_at_ms": _ms_or_none(self.stated_at), "settled_as": self.settled_as,
                "evidence_digest": self.evidence_digest, "reconciler_named": self.reconciler_named}


@dataclass(frozen=True, kw_only=True)
class BasisCommitDraft:
    """A basis commit as decided, committed at ``committed_version`` when
    ``refusal`` is ``None``. ``members`` pairs each compared name with its version;
    the registry compares versions only, so the other member fields are null."""

    kind: ClassVar[str] = KIND_BASIS_COMMIT
    win: ClassVar[str] = VERDICT_COMMITTED
    caller: UUID  # the committing agent
    members: tuple[tuple[str, int], ...]
    target_name: str
    expected_version: int
    committed_version: int | None
    refusal: str | None = None

    def __post_init__(self) -> None:
        if len(self.members) > BASIS_MAX_MEMBERS:
            raise ValueError(_TOO_MANY_MEMBERS)

    def details(self) -> dict[str, Any]:
        unread = {"owner_generation": None, "registration": None, "name_kind": None}
        members = [{"path_sha256": _sha256_hex(name), "version": version, **unread} for name, version in self.members]
        target = {"path_sha256": _sha256_hex(self.target_name), "expected_version": self.expected_version,
                  "committed_version": self.committed_version}
        return {"caller": str(self.caller), "members": members, "target": target}


@dataclass(frozen=True)
class RecordBracketDraft:
    """A ``record_on`` or ``record_off`` bracket. It names the library version
    that wrote it, so a reader can look up which decisions that span covers."""

    win: ClassVar[None] = None
    refusal: ClassVar[None] = None
    kind: str

    def __post_init__(self) -> None:
        if self.kind not in (KIND_RECORD_ON, KIND_RECORD_OFF):
            raise ValueError(f"a bracket is {KIND_RECORD_ON!r} or {KIND_RECORD_OFF!r}, got {self.kind!r}")

    def details(self) -> dict[str, Any]:
        return {"library_version": ccs.__version__}


DecisionDraft = EffectBeginDraft | EffectSettleDraft | BasisCommitDraft | RecordBracketDraft


@dataclass(frozen=True)
class DecisionEntry:
    """One chained entry: ``body`` is the canonical encoding of every field but
    ``digest``, and ``digest`` is the SHA-256 of ``body``."""

    body: str
    digest: str

    def fields(self) -> dict[str, Any]:
        """Every field but ``digest``, decoded afresh on each call."""
        return json.loads(self.body)


def chain_entry(draft: DecisionDraft, head: DecisionEntry | None, *,
                instance_id: str, recorded_at_ms: int) -> DecisionEntry:
    """The entry after ``head``, the store's newest entry, or the first entry of
    a store that has none. ``recorded_at_ms`` is the registry's clock."""
    seq, prev_digest = (1, GENESIS_DIGEST) if head is None else (head.fields()["seq"] + 1, head.digest)
    verdict = draft.win if draft.refusal is None else VERDICT_REFUSED
    body = _canonical({
        "format": DECISION_RECORD_FORMAT, "seq": seq, "prev_digest": prev_digest, "instance_id": instance_id,
        "kind": draft.kind, "verdict": verdict, "reason": draft.refusal, "recorded_at_ms": recorded_at_ms,
        **draft.details(),
    })
    return DecisionEntry(body=body, digest=_sha256_hex(body))


def encode(entry: DecisionEntry) -> str:
    """The entry as one line of canonical JSON, ``digest`` included."""
    return _canonical({**entry.fields(), "digest": entry.digest})


@dataclass(frozen=True)
class ChainBreak:
    """Where a run of entries stops being one unbroken history, and why."""

    seq: int
    cause: str


def chain_breaks(entries: Sequence[DecisionEntry], after_digest: str | None) -> tuple[ChainBreak, ...]:
    """Every break in ``entries``, in order: a digest that is not its body's, a
    first entry not starting from genesis, an entry without its predecessor's
    digest, a gap in the numbering. ``after_digest`` precedes the run, if known."""
    breaks: list[ChainBreak] = []
    expected_prev, previous_seq = after_digest, None
    for entry in entries:
        fields = entry.fields()
        seq, prev_digest = fields["seq"], fields["prev_digest"]
        if _sha256_hex(entry.body) != entry.digest:
            breaks.append(ChainBreak(seq, BREAK_DIGEST))
        if seq == 1 and prev_digest != GENESIS_DIGEST:
            breaks.append(ChainBreak(seq, BREAK_GENESIS))
        elif expected_prev is not None and prev_digest != expected_prev:
            breaks.append(ChainBreak(seq, BREAK_LINK))
        if previous_seq is not None and seq != previous_seq + 1:
            breaks.append(ChainBreak(seq, BREAK_SEQ_GAP))
        expected_prev, previous_seq = entry.digest, seq
    return tuple(breaks)
