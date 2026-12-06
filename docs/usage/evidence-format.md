# Evidence export format, version 1

An evidence export is a signed, append-only log of records, written so that
someone who did not write it can check it offline. Each record is a leaf of
an RFC 9162 Merkle tree, and Ed25519-signed checkpoints commit to the tree's
root as it grows. This page specifies the format and what the offline
verifier, `agent-coherence-verify-evidence`, checks.

The format and the verifier are part of this repository, under the
Apache-2.0 licence, so anyone who holds an export can check it with public
code. This package does not write exports.

## Contents

1. [What a verification can show](#what-a-verification-can-show)
2. [The three input files](#the-three-input-files)
3. [Encoding](#encoding)
4. [Leaves](#leaves)
5. [The tree](#the-tree)
6. [Checkpoints](#checkpoints)
7. [Keys and rotation](#keys-and-rotation)
8. [Redaction tombstones](#redaction-tombstones)
9. [Gap entries](#gap-entries)
10. [Full and subset exports](#full-and-subset-exports)
11. [Anchored checkpoints](#anchored-checkpoints)
12. [What the verifier checks](#what-the-verifier-checks)
13. [Running the verifier](#running-the-verifier)
14. [Format versions](#format-versions)
15. [Test vectors](#test-vectors)

## What a verification can show

The key holder, whoever holds the signing keys, can always rewrite the log,
sign the new history and hand over an export that is internally consistent.
Signatures alone therefore show only that the key holder signed something.
The log is tamper-evident only against an **external anchor the key holder
cannot rewrite**: a store that keeps each anchored checkpoint under a lock
that nobody, the key holder and the store's administrators included, can
shorten or remove before it expires.

The verifier therefore trusts two things the auditor brings, never the
export's word about them:

- **Key fingerprints**, received from the key holder through a channel other
  than the export (in person, in a signed letter, from a separate system).
- **Anchored checkpoints**, fetched by the auditor directly from the anchor,
  with the anchor's retention metadata.

Anything the export says about its own anchoring is reported as an
unverified claim and counts for nothing. Leaves after the last anchored
checkpoint the auditor supplies are answered "cannot tell": nothing shows
they were not rewritten, or that the log did not hold more.

Every check, and the verification as a whole, answers **pass**, **fail** or
**cannot tell**. "Cannot tell" is never counted as a pass.

## The three input files

| File | Holds | Comes from |
|---|---|---|
| The export | Leaves, checkpoints, consistency proofs, the key history | The key holder |
| The key fingerprints | One SHA-256 fingerprint per key id | The key holder, through a separate channel |
| The anchored checkpoints | Checkpoints with their retention metadata | The auditor, fetched from the anchor |

Each file is a JSON object whose `format` and `format_version` fields say
what it is:

| `format` | File |
|---|---|
| `agent-coherence-evidence-export` | The export |
| `agent-coherence-evidence-keys` | The key fingerprints |
| `agent-coherence-evidence-anchors` | The anchored checkpoints |

An object carrying a field this specification does not define is refused
(the verifier exits 4), and a leaf document carrying one fails the `records`
check, so a field added by a later version is never silently ignored. Only a
leaf's `header` is free-form.

## Encoding

Every file is UTF-8 JSON restricted to a subset, so that the RFC 8785
canonical form of any value in it is exact:

- object keys are ASCII strings, and no object repeats a key;
- strings are any Unicode text without lone surrogates;
- numbers are integers from -(2^53 - 1) to 2^53 - 1, never a fraction, an
  exponent, NaN or an infinity;
- `true`, `false`, `null`, arrays and objects are allowed.

Within that subset, RFC 8785 sorts object keys by code point, prints numbers
as decimal integers, and escapes only `"`, `\` and the control characters
U+0000 to U+001F (as `\b`, `\t`, `\n`, `\f`, `\r` or `\u00XX` with
lowercase hex). The canonical form is what gets hashed and signed.

Other encodings used below:

| Value | Encoding |
|---|---|
| SHA-256 digests and tree hashes | 64 lowercase hex digits |
| Public keys, signatures, payloads | Standard base64 with padding |
| Times inside the log | Integer milliseconds since the Unix epoch, UTC |
| Times in the anchored-checkpoints file | ISO 8601 text with a UTC offset, as the anchor reports them |

## Leaves

Each leaf is a **leaf document**, a JSON object. Its tree leaf hash commits
to the leaf's `format_version`, `seq` and `kind` apart from the rest of the
document, so that a withheld leaf still shows its position and kind:

```
body_sha256 = SHA-256(canonical(the leaf document without format_version, seq and kind))
leaf hash   = SHA-256(0x00 || canonical({"body_sha256": "<64 hex digits>",
                                         "format_version": ..., "kind": ..., "seq": ...}))
```

| Field | Kinds | Meaning |
|---|---|---|
| `format_version` | all | `1`: every leaf of an export has the export's format version |
| `seq` | all | The leaf's index in the log, from 0 |
| `kind` | all | `record`, `tombstone` or `gap` |
| `header` | all | A JSON object; required fields depend on the kind |
| `payload_sha256` | `record` only | SHA-256 of the record's payload bytes |
| `signature` | `tombstone` only | See [Redaction tombstones](#redaction-tombstones) |

A leaf may carry only the fields its kind lists.

A **record** commits to a header and a payload digest. The header is whatever
the writer records about the event, in the JSON subset. The payload is
opaque bytes and is carried in the export beside the leaf, not inside it, so
a payload can be withheld while the leaf hash stays checkable.

## The tree

Leaf hashes form a Merkle tree as RFC 9162 section 2.1 defines it, with
SHA-256: an interior node is `SHA-256(0x01 || left || right)`, and a tree of
`n > 1` leaves splits at the largest power of two below `n`. Inclusion
proofs and consistency proofs are the RFC 9162 audit paths, listed as hex
hashes, and are verified with the algorithms of RFC 9162 sections 2.1.3.2
and 2.1.4.2.

## Checkpoints

A checkpoint signs the root of the tree at one size.

| Field | Meaning |
|---|---|
| `format_version` | `1` |
| `log_id` | The log's identifier, the same in every checkpoint of a log |
| `tree_size` | Number of leaves the root covers, at least 1 |
| `root_hash` | The tree's root at that size |
| `time_ms` | When the checkpoint was made |
| `key_id` | The key that signed it |
| `signature` | Ed25519 signature over the signed message |

The signed message is the bytes `agent-coherence-evidence/1 checkpoint`, a
line feed, and then the canonical form of the checkpoint object without its
`signature` field. The prefix keeps a checkpoint signature from being reused
as any other kind of signature.

An export lists every checkpoint of the log, in order of tree size. Its last
checkpoint is at the export's `tree_size`. Each pair of adjacent checkpoints
of different sizes needs a consistency proof in the export's
`consistency_proofs`, each `{"from_size", "to_size", "path"}`. Two adjacent
checkpoints of the same size need no proof, but they must sign the same
root.

## Keys and rotation

The export's `keys` array is the key history, oldest first:

| Field | Meaning |
|---|---|
| `key_id` | The id checkpoints and tombstones name |
| `public_key` | The 32-byte raw Ed25519 public key |
| `valid_from_size` | The smallest tree size the key may sign |
| `valid_to_size` | The largest tree size the key may sign, or `null` for the current key |

A key may sign a checkpoint only within its range. Successive keys may share
one boundary size, so that the old key's last checkpoint and the new key's
first one can sit at the same size, but they never overlap further, and only
the last key may be open-ended.

A **rotation** from one key to the next is recorded by two adjacent
checkpoints: the last one the old key signed and the first one the new key
signed, joined by a consistency proof. The proof shows the new key's tree
extends the old key's, so a new key cannot be used to quietly replace
history signed by the old one. Every rotation in the key history needs such
a pair. The writer should anchor both checkpoints of every rotation.

A key's **fingerprint** is the SHA-256 of its 32 raw public-key bytes, in
lowercase hex. The auditor's fingerprints file maps each key id to the
fingerprint the auditor received:

```json
{
  "format": "agent-coherence-evidence-keys",
  "format_version": 1,
  "fingerprints": {"k1": "<64 hex digits>", "k2": "<64 hex digits>"}
}
```

## Redaction tombstones

To withhold a record, for example one whose payload must be erased, the
writer appends a **tombstone** leaf that names it, and from then on exports
carry only the record's position, kind and body digest:
`{"seq": n, "kind": "record", "body_sha256": "<hex>"}`, with no leaf document
and no payload. The verifier rebuilds the leaf hash from them, taking
`format_version` from the export, so the withheld record keeps its place in
the tree and every checkpoint stays checkable.

**Only a record may be withheld.** A withheld gap entry would hide that
records may be missing, and a withheld tombstone would hide who ordered a
redaction. The leaf hash commits to the kind, so neither can be withheld
under the label of a record without changing every root that covers it.
Because tombstones and gap entries can never be withheld and stay readable
in every full export for as long as the log is kept, a tombstone's `actor`,
`reason` and other header fields, and a gap entry's header, must not hold
personal data: name the actor by a role or a pseudonymous identifier.

A tombstone's header holds:

| Field | Meaning |
|---|---|
| `actor` | Who ordered the redaction, as the writer records it: a role or a pseudonymous identifier, never personal data |
| `key_id` | The key that signed the tombstone |
| `redacts_seq` | The withheld leaf's `seq`, lower than the tombstone's own |
| `redacted_leaf_hash` | The withheld leaf's leaf hash |

Other header fields, such as a reason or a time, are allowed. The tombstone's
`signature` is an Ed25519 signature over `agent-coherence-evidence/1
tombstone`, a line feed, and the canonical form of the leaf document without
its `signature` field. The signing key must be in the key history and valid
at the tree size `seq + 1`, the first tree that holds the tombstone. The
signature shows the log's key holder recorded the redaction and the actor it
names; it does not show the named actor approved it.

A withheld leaf passes only if it is a record and a signed tombstone in the
same export names it, and a tombstone's kept hash must equal the hash of the
leaf it names.

## Gap entries

When the writer knows it failed to record events, for example after a
restart, it appends a **gap** leaf whose header names the span it missed:

| Field | Meaning |
|---|---|
| `from_ms` | Start of the span |
| `to_ms` | End of the span, not before `from_ms` |

A `reason` and other fields are allowed. The verifier answers "cannot tell"
for each gap entry and names the span: records from it may be missing. A gap
entry can never be withheld: one withheld anyway fails the `records` check,
and because its leaf hash still shows it is a gap entry, the `gaps` check
answers "cannot tell" for it too, without a span to name. A subset export
answers "cannot tell" for the leaves it leaves out, so neither a redaction
nor a subset hides a gap entry.

## Full and subset exports

The export's top-level fields:

| Field | Meaning |
|---|---|
| `format`, `format_version` | `agent-coherence-evidence-export`, `1` |
| `log_id` | The log's identifier |
| `kind` | `full` or `subset` |
| `tree_size` | The size of the tree the export describes: its last checkpoint's |
| `entries` | The leaves it carries |
| `checkpoints` | Every checkpoint, in order of tree size |
| `consistency_proofs` | One proof per adjacent pair of checkpoints of different sizes |
| `keys` | The key history |
| `anchor_claims` | Optional: what the writer says about anchoring, never verified |

Each entry is `{"seq", "leaf", "payload"}` for a record, `{"seq", "leaf"}`
for a tombstone or gap entry, or `{"seq", "kind", "body_sha256"}` for a
withheld record.

A **full** export lists every leaf from 0 to `tree_size - 1`, once and in
order. The verifier rebuilds the tree from them and compares its root with
every checkpoint.

A **subset** export lists some leaves, in rising order, each with an
`inclusion_proof` against the root of the checkpoint at `tree_size`. It
proves those leaves are in the log, at those positions, without carrying the
rest; it says nothing about the leaves it leaves out. A subset still carries
every checkpoint, consistency proof and key, and a tombstone for each
withheld leaf it carries.

Any leaf a subset leaves out may be a gap entry, so the `gaps` check answers
"cannot tell" for every subset export, and a subset never verifies with exit
code 0. Only a full export can show that none of its leaves is a gap entry.
A left-out leaf may also be another tombstone that names a withheld record
the subset carries, so a subset cannot show every party that ordered a
redaction; only a full export shows them all. The `records` check therefore
answers "cannot tell" for each withheld leaf a subset carries, naming it.

## Anchored checkpoints

The writer copies checkpoints, including both checkpoints of every key
rotation, to an anchor that keeps each one under a lock. The auditor fetches
them from the anchor directly, together with the anchor's retention
metadata, and writes them into the anchored-checkpoints file:

```json
{
  "format": "agent-coherence-evidence-anchors",
  "format_version": 1,
  "anchors": [
    {
      "checkpoint": {"format_version": 1, "log_id": "...", "tree_size": 12, "...": "..."},
      "retention": {
        "mode": "compliance",
        "retain_until": "2033-01-01T00:00:00Z",
        "fetched_at": "2026-02-01T00:00:00Z",
        "source": "s3://example-bucket/log/checkpoint-000012.json"
      }
    }
  ]
}
```

| Retention field | Meaning |
|---|---|
| `mode` | `compliance` when the anchor reports a lock that nobody, its administrators included, can shorten or remove; any other value is copied as the anchor reports it |
| `retain_until` | When the lock expires, as the anchor reports it |
| `fetched_at` | When the auditor fetched the checkpoint |
| `source` | Optional: where it was fetched from |

An anchored checkpoint counts toward coverage only when its mode is
`compliance` and its lock had not expired when fetched (`retain_until` is
later than `fetched_at`). Otherwise the verifier answers "cannot tell" for
it.
An anchored checkpoint whose `log_id` is not the export's fails: one key
may sign several logs, and coverage counts only for the log it names.

A lock stops a stored version from being changed or deleted, but whoever
can write to the anchor may still add a newer version of the same object, such
as a checkpoint re-signed over a rewritten history. Supply every version of
each anchored object, not only the newest: a version whose root differs from
the export's root at that size fails.

On Amazon S3 with Object Lock, for example, list every version of each
anchored object, then fetch each version by its version id, with its
retention:

```bash
aws s3api list-object-versions --bucket BUCKET --prefix KEY
aws s3api get-object --bucket BUCKET --key KEY --version-id VERSION checkpoint.json
aws s3api get-object-retention --bucket BUCKET --key KEY --version-id VERSION
```

The second command prints `{"Retention": {"Mode": "COMPLIANCE", "RetainUntilDate": "..."}}`.
Write `"mode": "compliance"` only when `Mode` is `COMPLIANCE`. A `GOVERNANCE`
lock can be removed by a user with the right permission, so record it as
`"governance"` and it will not count.

## What the verifier checks

The text report and the error messages escape control and format characters
taken from the input files, so a crafted identifier cannot rewrite the
terminal; `--json` prints the same strings JSON-escaped.

| Check | Pass | Fail | Cannot tell |
|---|---|---|---|
| `records` | The leaves are listed as the export's kind requires; every carried leaf has exactly the fields its kind allows, the export's format version, and a `seq` that matches its position; only records carry a payload, and each matches its digest; every tombstone is signed, names an actor, a key and an earlier leaf, and keeps that leaf's hash; every gap entry's span is in order; and every withheld leaf is a record with a signed tombstone that names it | Any of these does not hold, naming the leaf | All of these hold, and a subset carries a withheld leaf, naming it: a tombstone the subset leaves out may also name it |
| `tree` (full) | The leaves hash to the root of every checkpoint | A root differs, naming the leaves it covers since the last matching checkpoint | — |
| `inclusion` (subset) | Every carried leaf's inclusion proof leads to the root at `tree_size` | A proof does not, naming the leaf, or no checkpoint is at `tree_size` | — |
| `keys` | Every key's fingerprint equals the supplied one, the validity ranges are in order, and every rotation is backed by a consistency proof | A fingerprint differs, the ranges overlap, or a rotation has no proof that verifies | A key has no supplied fingerprint, no fingerprints were supplied, or a fingerprint was supplied for a key the export does not list (the log may have rotated to it after the export ends) |
| `signatures` | Every checkpoint, tombstone and anchored-checkpoint signature verifies under a listed key valid at its size | One does not | — |
| `consistency` | Adjacent checkpoints are consistent, all belong to the export's log, and the last is at `tree_size` | A proof is missing or does not verify, two checkpoints at one size sign different roots, or the last checkpoint is not at `tree_size` | — |
| `anchors` | Every supplied anchored checkpoint matches the export and is under a compliance lock, and the last one is at `tree_size` | One belongs to another log, differs from the export's root at its size, lies beyond the end of the export, has a signature that does not verify, or (in a subset) has no checkpoint of the same size in the export to compare with | No anchored checkpoints were supplied, one is not under a compliance lock in force, or leaves lie after the last one counted (naming them) |
| `gaps` | The export is full and no leaf is a gap entry | — | A leaf is a gap entry, naming its span unless the entry is withheld, or the export is a subset, whose left-out leaves may be gap entries |

The verification fails when any check fails. Otherwise it cannot tell when
any check cannot tell, and it passes only when every check passes.

An export truncated after the last anchored checkpoint reads "cannot tell"
for the leaves past it, the same as an untruncated one: nothing outside the
export says how long the log was. The same truncation before an anchored
checkpoint fails, because the anchor covers leaves the export no longer
has.

## Running the verifier

Install the `evidence` extra, which adds the Ed25519 library:

```bash
pip install 'agent-coherence[evidence]'
agent-coherence-verify-evidence export.json --keys keys.json --anchors anchors.json
agent-coherence-verify-evidence export.json --keys keys.json --anchors anchors.json --json
```

The command reads the three files and nothing else, opens no network
connection, and writes only its report, to stdout. `--keys` and `--anchors`
are optional, and leaving either out makes the checks that need it answer
"cannot tell".

| Exit code | Meaning |
|---|---|
| `0` | Pass |
| `1` | Fail |
| `2` | Usage error |
| `3` | Cannot tell |
| `4` | An input could not be read: missing, outside the JSON subset, malformed, or of a format version this verifier does not read; the reason goes to stderr |
| `5` | The signature library is missing: install `agent-coherence[evidence]` |

A subset export exits `3` at best, because its `gaps` check cannot tell, so
a pipeline that accepts only exit code `0` accepts only full exports.

With `--json` the report is one JSON object: the overall `verdict`
(`pass`, `fail` or `cannot_tell`), the export's `log_id`, `kind`,
`tree_size` and `format_version`, the `checks` (each with a `name`, a
`verdict` and its `findings`), and the export's `unverified_claims`. A
finding has a `verdict` and a `message`, and when it concerns particular
leaves, `first_seq` and `end_seq` (the leaves `first_seq <= seq < end_seq`);
a finding about a gap entry the export carries also has its span as
`from_ms` and `to_ms`.

The same verification is available in Python:

```python
from pathlib import Path

from ccs.replay.evidence import load_json_file, parse_anchors, parse_export, parse_fingerprints, verify_evidence

report = verify_evidence(
    parse_export(load_json_file(Path("export.json"))),
    fingerprints=parse_fingerprints(load_json_file(Path("keys.json"))),
    anchors=parse_anchors(load_json_file(Path("anchors.json"))),
)
print(report.verdict)
```

## Format versions

Every file, leaf document and checkpoint names its `format_version`. Version
1 is the only one so far. A later version gets a new number whenever it
adds, removes or changes the meaning of a field, and the verifier keeps
reading every version ever written, so an export stays verifiable after its
writer has moved on. A verifier that meets a version it does not know
refuses the input (exit 4) rather than guess.

## Test vectors

`tests/fixtures/evidence/` holds exports, fingerprints and anchored
checkpoints for each case above: a valid export, an edited payload, a
truncated tail, a rotation without its proof, signed and unsigned
tombstones, a gap entry, a gap entry and a tombstone each withheld under a
signed tombstone, a wrong fingerprint, a subset, and a history rewritten and
re-signed with the real keys. Four more pin down the encoding and the
proofs: a valid export written with its object keys out of canonical order,
a valid export with non-ASCII text in a header string and another with a
`/` in one (the canonical form writes both as they are), and a subset whose
checkpoint at size 10 comes from a fork, which, without anchored
checkpoints, only the consistency proof from size 10 to size 12 shows.
`generate.py` in that directory writes them; it implements this
specification without importing the verifier, and signs with two test-only
keys whose private halves are derived from public labels, so they prove
nothing outside the tests.
