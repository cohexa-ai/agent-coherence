# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Evidence export format: reading the files, canonical JSON and tree hashing.

``docs/usage/evidence-format.md`` is the specification. This module reads the
three inputs a verification takes (the export, the key fingerprints and the
anchored checkpoints), refusing anything outside the format's JSON subset,
and implements the RFC 8785 canonical form and RFC 9162 tree hashing the
checks rely on. It reads files only and never opens a network connection.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, TypeVar

EXPORT_FORMAT = "agent-coherence-evidence-export"
KEYS_FORMAT = "agent-coherence-evidence-keys"
ANCHORS_FORMAT = "agent-coherence-evidence-anchors"
# Every format version ever emitted. A reader keeps accepting each of them.
FORMAT_VERSIONS = frozenset({1})
CHECKPOINT_DOMAIN = b"agent-coherence-evidence/1 checkpoint\n"
TOMBSTONE_DOMAIN = b"agent-coherence-evidence/1 tombstone\n"
COMPLIANCE_MODE = "compliance"
# A leaf hash commits to these fields apart from the rest of the leaf document, so a
# withheld leaf still shows its position and kind while its body stays hidden.
LEAF_HEAD_FIELDS = ("format_version", "seq", "kind")
# Integers beyond 2**53 - 1 lose precision in JSON readers that use doubles,
# and RFC 8785 serializes numbers as doubles, so the subset stops there.
MAX_SAFE_INTEGER = 2**53 - 1

_DIGEST = re.compile(r"[0-9a-f]{64}")
_Item = TypeVar("_Item")


class EvidenceFormatError(ValueError):
    """An input is outside the format's JSON subset, malformed, or of a version this reader does not know."""


# --- the JSON subset and its canonical form -------------------------------------


def load_json_file(path: Path) -> Any:
    """Read one input file; every problem is an :class:`EvidenceFormatError` naming the file."""
    try:
        text = path.read_bytes().decode("utf-8")
    except OSError as exc:
        raise EvidenceFormatError(f"{path}: cannot read the file: {exc.strerror or exc}") from exc
    except UnicodeDecodeError as exc:
        raise EvidenceFormatError(f"{path}: not UTF-8 text") from exc
    try:
        return parse_json(text)
    except EvidenceFormatError as exc:
        raise EvidenceFormatError(f"{path}: {exc}") from exc


def parse_json(text: str) -> Any:
    """Parse JSON text in the format's subset: no duplicate keys, and no number but a safe integer."""
    try:
        value = json.loads(text, object_pairs_hook=_unique_object, parse_int=_short_integer)
        require_subset(value)
    except json.JSONDecodeError as exc:
        raise EvidenceFormatError(f"not JSON: {exc}") from exc
    except RecursionError as exc:
        raise EvidenceFormatError("nested too deeply") from exc
    return value


def require_subset(value: Any, where: str = "$") -> None:
    """Raise unless *value* uses only ASCII object keys, strings, safe integers, booleans, null, arrays and objects."""
    if value is None or isinstance(value, bool):
        return
    if isinstance(value, int):
        if abs(value) > MAX_SAFE_INTEGER:
            raise EvidenceFormatError(f"{where}: integer {value} is beyond 2**53 - 1")
    elif isinstance(value, str):
        if not _is_scalar_text(value):
            raise EvidenceFormatError(f"{where}: a string holds a lone surrogate")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            require_subset(item, f"{where}[{index}]")
    elif isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str) or not key.isascii():
                raise EvidenceFormatError(f"{where}: object key {key!r} is not ASCII")
            require_subset(item, f"{where}.{key}")
    elif isinstance(value, float):
        raise EvidenceFormatError(f"{where}: number {value!r} is not an integer; the format allows integers only")
    else:
        raise EvidenceFormatError(f"{where}: a {type(value).__name__} is outside the format's JSON subset")


def canonical_json(value: Any) -> bytes:
    """The RFC 8785 canonical form of a value in the subset.

    Within the subset, sorting ASCII keys by code point equals RFC 8785's
    UTF-16 order, safe integers print as RFC 8785 prints them, and Python's
    string escapes are the ones RFC 8785 prescribes, so this is exact.
    """
    require_subset(value)
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise EvidenceFormatError(f"object key {key!r} appears twice")
        result[key] = value
    return result


def _short_integer(text: str) -> int:
    # Refused before int() so a thousands-digit number never reaches Python's
    # digit limit, which raises a plain ValueError instead of a format error.
    if len(text.lstrip("-")) > 16:
        raise EvidenceFormatError(f"integer {text[:20]}... is beyond 2**53 - 1")
    return int(text)


def _is_scalar_text(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


# --- RFC 9162 tree hashing ----------------------------------------------------------


def merkle_leaf_hash(data: bytes) -> bytes:
    return hashlib.sha256(b"\x00" + data).digest()


def merkle_node_hash(left: bytes, right: bytes) -> bytes:
    return hashlib.sha256(b"\x01" + left + right).digest()


def leaf_body_sha256(leaf: Mapping[str, Any]) -> bytes:
    """SHA-256 of the canonical leaf document without its format_version, seq and kind."""
    return hashlib.sha256(canonical_json({name: value for name, value in leaf.items()
                                          if name not in LEAF_HEAD_FIELDS})).digest()


def leaf_hash_from_body(format_version: Any, seq: Any, kind: Any, body_sha256: bytes) -> bytes:
    """The tree leaf hash of a leaf given its format_version, seq, kind and body digest.

    The values come from untrusted input and are hashed as they are, so a
    malformed leaf still gets a hash, one no honest tree holds.
    """
    head = {"body_sha256": body_sha256.hex(), "format_version": format_version, "kind": kind, "seq": seq}
    return merkle_leaf_hash(canonical_json(head))


def leaf_hash(leaf: Mapping[str, Any]) -> bytes:
    """The tree leaf hash of a leaf document."""
    return leaf_hash_from_body(leaf.get("format_version"), leaf.get("seq"), leaf.get("kind"), leaf_body_sha256(leaf))


def key_fingerprint(public_key: bytes) -> str:
    """SHA-256 of the 32-byte raw Ed25519 public key, as lowercase hex."""
    return hashlib.sha256(public_key).hexdigest()


def merkle_roots(leaf_hashes: Sequence[bytes], sizes: Iterable[int]) -> dict[int, bytes]:
    """The tree root at each of *sizes*, in one pass over the leaves.

    Sizes below 1 or beyond the leaves are left out of the result.
    """
    wanted = {size for size in sizes if 1 <= size <= len(leaf_hashes)}
    roots: dict[int, bytes] = {}
    frontier: list[tuple[int, bytes]] = []  # perfect subtrees, largest first
    for count, leaf in enumerate(leaf_hashes, start=1):
        frontier.append((1, leaf))
        while len(frontier) > 1 and frontier[-1][0] == frontier[-2][0]:
            (width, right), (_, left) = frontier.pop(), frontier.pop()
            frontier.append((2 * width, merkle_node_hash(left, right)))
        if count in wanted:
            roots[count] = _fold_frontier(frontier)
    return roots


def _fold_frontier(frontier: list[tuple[int, bytes]]) -> bytes:
    root = frontier[-1][1]
    for _width, subtree in reversed(frontier[:-1]):
        root = merkle_node_hash(subtree, root)
    return root


def verify_inclusion(index: int, size: int, leaf: bytes, path: Sequence[bytes], root: bytes) -> bool:
    """RFC 9162 section 2.1.3.2: is *leaf* at *index* of the tree of *size* with *root*?"""
    if not 0 <= index < size:
        return False
    fn, sn, result = index, size - 1, leaf
    for sibling in path:
        if sn == 0:
            return False
        if fn & 1 or fn == sn:
            result = merkle_node_hash(sibling, result)
            while fn and not fn & 1:
                fn, sn = fn >> 1, sn >> 1
        else:
            result = merkle_node_hash(result, sibling)
        fn, sn = fn >> 1, sn >> 1
    return sn == 0 and result == root


def verify_consistency(first: int, second: int, first_root: bytes, second_root: bytes,
                       path: Sequence[bytes]) -> bool:
    """RFC 9162 section 2.1.4.2: does the tree of *second* extend the tree of *first*?

    Defined for ``0 < first < second``; equal sizes need equal roots and no proof.
    """
    if not 0 < first < second or not path:
        return False
    hashes = [first_root, *path] if first & (first - 1) == 0 else list(path)
    fn, sn = first - 1, second - 1
    while fn & 1:
        fn, sn = fn >> 1, sn >> 1
    fr = sr = hashes[0]
    for sibling in hashes[1:]:
        if sn == 0:
            return False
        if fn & 1 or fn == sn:
            fr, sr = merkle_node_hash(sibling, fr), merkle_node_hash(sibling, sr)
            while fn and not fn & 1:
                fn, sn = fn >> 1, sn >> 1
        else:
            sr = merkle_node_hash(sr, sibling)
        fn, sn = fn >> 1, sn >> 1
    return sn == 0 and fr == first_root and sr == second_root


# --- the parsed inputs -------------------------------------------------------------


@dataclass(frozen=True)
class Checkpoint:
    log_id: str
    tree_size: int
    root_hash: bytes
    time_ms: int
    key_id: str
    signature: bytes
    signed_message: bytes  # the domain prefix and the canonical form of every field but the signature


@dataclass(frozen=True)
class KeyEntry:
    key_id: str
    public_key: bytes
    valid_from_size: int
    valid_to_size: int | None  # None: the current key, valid from valid_from_size on

    def is_valid_at(self, size: int) -> bool:
        return self.valid_from_size <= size and (self.valid_to_size is None or size <= self.valid_to_size)


@dataclass(frozen=True)
class Entry:
    seq: int
    leaf: Mapping[str, Any] | None  # the leaf document, or None for a withheld leaf
    payload: bytes | None
    withheld_kind: str | None  # a withheld leaf's kind and body digest; None for a carried leaf
    body_sha256: bytes | None
    inclusion_proof: tuple[bytes, ...] | None  # subset exports only


@dataclass(frozen=True)
class ConsistencyProof:
    from_size: int
    to_size: int
    path: tuple[bytes, ...]


@dataclass(frozen=True)
class EvidenceExport:
    format_version: int
    log_id: str
    kind: str  # "full" or "subset"
    tree_size: int
    entries: tuple[Entry, ...]
    checkpoints: tuple[Checkpoint, ...]
    consistency_proofs: tuple[ConsistencyProof, ...]
    keys: tuple[KeyEntry, ...]
    anchor_claims: tuple[Any, ...]  # what the export says about anchoring; never verified


@dataclass(frozen=True)
class AnchoredCheckpoint:
    checkpoint: Checkpoint
    mode: str
    retain_until: datetime
    fetched_at: datetime
    source: str | None


_EXPORT_FIELDS = ("format", "format_version", "log_id", "kind", "tree_size", "entries",
                  "checkpoints", "consistency_proofs", "keys")
_CHECKPOINT_FIELDS = ("format_version", "log_id", "tree_size", "root_hash", "time_ms", "key_id", "signature")


def parse_export(value: Any) -> EvidenceExport:
    """Read an export document (already loaded with :func:`load_json_file`)."""
    document = _versioned(value, EXPORT_FORMAT, "export")
    _fields(document, "export", _EXPORT_FIELDS, optional=("anchor_claims",))
    kind = _choice(document, "kind", ("full", "subset"), "export")
    return EvidenceExport(
        format_version=document["format_version"],
        log_id=_text(document, "log_id", "export"),
        kind=kind,
        tree_size=_integer(document, "tree_size", "export", minimum=1),
        entries=_each(document, "entries", lambda item, where: _entry(item, where, kind)),
        checkpoints=_each(document, "checkpoints", _checkpoint),
        consistency_proofs=_each(document, "consistency_proofs", _consistency_proof),
        keys=_each(document, "keys", _key),
        anchor_claims=tuple(_array(document, "anchor_claims", "export") if "anchor_claims" in document else ()),
    )


def _each(document: Mapping[str, Any], name: str, read: Callable[[Any, str], _Item]) -> tuple[_Item, ...]:
    items = document[name]
    if not isinstance(items, list):
        raise EvidenceFormatError(f"{name}: expected an array")
    return tuple(read(item, f"{name}[{index}]") for index, item in enumerate(items))


def parse_fingerprints(value: Any) -> dict[str, str]:
    """Read the auditor's key fingerprints: key id to lowercase hex SHA-256 of the raw public key."""
    document = _versioned(value, KEYS_FORMAT, "keys")
    _fields(document, "keys", ("format", "format_version", "fingerprints"))
    fingerprints = document["fingerprints"]
    if not isinstance(fingerprints, dict):
        raise EvidenceFormatError("keys.fingerprints: expected an object")
    for key_id in fingerprints:
        _digest(fingerprints, key_id, "keys.fingerprints")
    return dict(fingerprints)


def parse_anchors(value: Any) -> tuple[AnchoredCheckpoint, ...]:
    """Read the anchored checkpoints the auditor fetched from the anchor, with their retention."""
    document = _versioned(value, ANCHORS_FORMAT, "anchors")
    _fields(document, "anchors", ("format", "format_version", "anchors"))
    return _each(document, "anchors", _anchor)


def _anchor(value: Any, where: str) -> AnchoredCheckpoint:
    _fields(value, where, ("checkpoint", "retention"))
    retention = value["retention"]
    _fields(retention, f"{where}.retention", ("mode", "retain_until", "fetched_at"), optional=("source",))
    return AnchoredCheckpoint(
        checkpoint=_checkpoint(value["checkpoint"], f"{where}.checkpoint"),
        mode=_text(retention, "mode", f"{where}.retention"),
        retain_until=_instant(retention, "retain_until", f"{where}.retention"),
        fetched_at=_instant(retention, "fetched_at", f"{where}.retention"),
        source=_text(retention, "source", f"{where}.retention") if "source" in retention else None,
    )


def _entry(value: Any, where: str, kind: str) -> Entry:
    required = ("seq", "inclusion_proof") if kind == "subset" else ("seq",)
    _fields(value, where, required, optional=("leaf", "payload", "kind", "body_sha256"))
    if ("leaf" in value) == ("body_sha256" in value):
        raise EvidenceFormatError(f"{where}: carries exactly one of leaf and body_sha256")
    if ("kind" in value) != ("body_sha256" in value):
        raise EvidenceFormatError(f"{where}: a withheld leaf carries its kind with its body_sha256, and a carried "
                                  f"leaf carries neither")
    if "payload" in value and "leaf" not in value:
        raise EvidenceFormatError(f"{where}: a withheld leaf carries no payload")
    if "leaf" in value and not isinstance(value["leaf"], dict):
        raise EvidenceFormatError(f"{where}.leaf: expected an object")
    return Entry(
        seq=_integer(value, "seq", where),
        leaf=value.get("leaf"),
        payload=_base64(value, "payload", where) if "payload" in value else None,
        withheld_kind=_text(value, "kind", where) if "kind" in value else None,
        body_sha256=_digest(value, "body_sha256", where) if "body_sha256" in value else None,
        inclusion_proof=_digests(value, "inclusion_proof", where) if kind == "subset" else None,
    )


def _checkpoint(value: Any, where: str) -> Checkpoint:
    _fields(value, where, _CHECKPOINT_FIELDS)
    _known_version(value, where)
    body = {name: item for name, item in value.items() if name != "signature"}
    return Checkpoint(
        log_id=_text(value, "log_id", where),
        tree_size=_integer(value, "tree_size", where, minimum=1),
        root_hash=_digest(value, "root_hash", where),
        time_ms=_integer(value, "time_ms", where),
        key_id=_text(value, "key_id", where),
        signature=_base64(value, "signature", where),
        signed_message=CHECKPOINT_DOMAIN + canonical_json(body),
    )


def _consistency_proof(value: Any, where: str) -> ConsistencyProof:
    _fields(value, where, ("from_size", "to_size", "path"))
    return ConsistencyProof(
        from_size=_integer(value, "from_size", where, minimum=1),
        to_size=_integer(value, "to_size", where, minimum=1),
        path=_digests(value, "path", where),
    )


def _key(value: Any, where: str) -> KeyEntry:
    _fields(value, where, ("key_id", "public_key", "valid_from_size", "valid_to_size"))
    public_key = _base64(value, "public_key", where)
    if len(public_key) != 32:
        raise EvidenceFormatError(f"{where}.public_key: an Ed25519 public key is 32 bytes, not {len(public_key)}")
    valid_to = value["valid_to_size"]
    return KeyEntry(
        key_id=_text(value, "key_id", where),
        public_key=public_key,
        valid_from_size=_integer(value, "valid_from_size", where, minimum=1),
        valid_to_size=None if valid_to is None else _integer(value, "valid_to_size", where, minimum=1),
    )


# --- field readers ----------------------------------------------------------------


def _versioned(value: Any, expected_format: str, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise EvidenceFormatError(f"{where}: expected a JSON object")
    require_subset(value, where)
    if value.get("format") != expected_format:
        raise EvidenceFormatError(f"{where}: format is {value.get('format')!r}, expected {expected_format!r}")
    _known_version(value, where)
    return value


def _known_version(value: dict[str, Any], where: str) -> None:
    version = value.get("format_version")
    if not is_known_version(version):
        known = ", ".join(str(v) for v in sorted(FORMAT_VERSIONS))
        raise EvidenceFormatError(f"{where}: format version {version!r} is not one this verifier reads ({known})")


def _fields(value: Any, where: str, required: Sequence[str], optional: Sequence[str] = ()) -> None:
    if not isinstance(value, dict):
        raise EvidenceFormatError(f"{where}: expected a JSON object")
    missing = [name for name in required if name not in value]
    unknown = sorted(set(value) - set(required) - set(optional))
    if missing:
        raise EvidenceFormatError(f"{where}: missing {', '.join(missing)}")
    if unknown:
        raise EvidenceFormatError(f"{where}: unknown field {', '.join(unknown)}")


def _text(value: Mapping[str, Any], name: str, where: str) -> str:
    item = value[name]
    if not isinstance(item, str) or not item:
        raise EvidenceFormatError(f"{where}.{name}: expected a non-empty string")
    return item


def _integer(value: Mapping[str, Any], name: str, where: str, minimum: int = 0) -> int:
    item = value[name]
    if isinstance(item, bool) or not isinstance(item, int) or item < minimum:
        raise EvidenceFormatError(f"{where}.{name}: expected an integer of at least {minimum}")
    return item


def _choice(value: Mapping[str, Any], name: str, choices: Sequence[str], where: str) -> str:
    if value[name] not in choices:
        raise EvidenceFormatError(f"{where}.{name}: expected one of {', '.join(choices)}")
    return value[name]


def _array(value: Mapping[str, Any], name: str, where: str) -> list[Any]:
    item = value[name]
    if not isinstance(item, list):
        raise EvidenceFormatError(f"{where}.{name}: expected an array")
    return item


def is_known_version(value: Any) -> bool:
    """True for a format version this verifier reads; the value is untrusted and may be unhashable."""
    return isinstance(value, int) and not isinstance(value, bool) and value in FORMAT_VERSIONS


def is_digest(value: Any) -> bool:
    """True for a SHA-256 digest written as 64 lowercase hex digits."""
    return isinstance(value, str) and _DIGEST.fullmatch(value) is not None


def _digest(value: Mapping[str, Any], name: str, where: str) -> bytes:
    item = value[name]
    if not is_digest(item):
        raise EvidenceFormatError(f"{where}.{name}: expected 64 lowercase hex digits")
    return bytes.fromhex(item)


def _digests(value: Mapping[str, Any], name: str, where: str) -> tuple[bytes, ...]:
    items = _array(value, name, where)
    return tuple(_digest({name: item}, name, f"{where}[{index}]") for index, item in enumerate(items))


def _base64(value: Mapping[str, Any], name: str, where: str) -> bytes:
    item = value[name]
    try:
        if not isinstance(item, str):
            raise TypeError
        return base64.b64decode(item, validate=True)
    except (TypeError, ValueError) as exc:  # binascii.Error is a ValueError; non-ASCII text raises ValueError
        raise EvidenceFormatError(f"{where}.{name}: expected standard base64") from exc


def _instant(value: Mapping[str, Any], name: str, where: str) -> datetime:
    text = _text(value, name, where)
    try:
        instant = datetime.fromisoformat(text)
    except ValueError as exc:
        raise EvidenceFormatError(f"{where}.{name}: expected an ISO 8601 time, got {text!r}") from exc
    if instant.tzinfo is None:
        raise EvidenceFormatError(f"{where}.{name}: the time {text!r} names no UTC offset")
    return instant
