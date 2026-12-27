# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The guide's effect-outcome record vocabulary is the one the code answers with.

A caller branches on the reason a refused begin or settle carries, and on the
reason of the two errors the effect verbs raise. ``EFFECT_REASONS`` is that
closed set, and the guide's "Effect-outcome record" section publishes it as one
table. This test parses the table and compares it with the set, so a reason
added on one side only fails here: a caller would otherwise branch on a word
nothing documents, or on one that never arrives.

The record lives in one store, so the guide must never tell a reader it works
across hosts or stays available when that store does not. The second test
fails on any such wording in the section, or anywhere else in the guide that
talks about the record.

The section's headline example is the code a reader copies, so the third test
runs it on a SQLite store and checks that the basis member it records carries
the registration its input was read under.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import EFFECT_REASONS
from ccs.core.hashing import compute_content_hash
from ccs.core.types import EFFECT_KEY_MAX_BYTES, EFFECT_STATE_CONFIRMED, EffectRecord

_GUIDE_PATH = Path(__file__).resolve().parents[1] / "docs" / "guide.md"

_SECTION_HEADING = "## Effect-outcome record"
_REASON_TABLE_HEADING = "### Refusals and what to do"
_EXAMPLE_HEADING = "### Begin, settle and read"

# Words that only a claim about more than one host or about availability would
# use. ``HA`` is matched case-sensitively, so the English "ha" never trips it.
_AVAILABILITY_WORDING = re.compile(
    r"cross[- ]?host|multi[- ]?host|across hosts|between hosts|high[- ]availability"
    r"|fail[- ]?over|replica|replicat",
    re.IGNORECASE,
)
_HA = re.compile(r"\bHA\b")

# What marks a paragraph elsewhere in the guide as one about the record.
_RECORD_CUES = ("effect_begin", "effect_settle", "get_effect_record", "effect-outcome record")


def _normalized(text: str) -> str:
    """Collapse every run of whitespace, so a wrapped sentence still matches."""
    return " ".join(text.split())


def _effect_section(guide: str) -> str:
    """The guide's effect-outcome record section, up to the next top-level heading."""
    assert f"\n{_SECTION_HEADING}\n" in guide, "the guide has no effect-outcome record section"
    return guide.split(f"\n{_SECTION_HEADING}\n", 1)[1].split("\n## ", 1)[0]


def _first_table(section: str, heading: str) -> list[dict[str, str]]:
    """The first table under ``heading`` in ``section``, one dict per body row
    keyed by the header cells with their backticks stripped.

    A subsection that loses its heading or its table yields an empty list,
    which fails the comparison below rather than passing vacuously.
    """
    body = _subsection(section, heading)
    header: list[str] | None = None
    rows: list[dict[str, str]] = []
    for line in body.splitlines():
        if not line.startswith("|"):
            if rows:
                break
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if header is None:
            header = [cell.strip("`") for cell in cells]
        elif not line.startswith("|---"):
            rows.append(dict(zip(header, cells)))
    return rows


def _token(cell: str) -> str:
    """A cell that holds one wire token in backticks, as the token."""
    assert cell.startswith("`") and cell.endswith("`"), f"not a single token: {cell!r}"
    return cell.strip("`")


def _units(text: str) -> list[str]:
    """``text`` cut into paragraphs, with each table row and each list item its
    own unit, so a match is reported with the claim it sits in."""
    return [unit for unit in re.split(r"\n\s*\n|\n(?=\|)|\n(?=\s*- )", text) if unit.strip()]


@pytest.fixture(scope="module")
def guide() -> str:
    return _GUIDE_PATH.read_text(encoding="utf-8")


def test_reason_table_is_exactly_the_closed_set(guide: str) -> None:
    """The reasons the guide's table lists are ``EFFECT_REASONS``, each once."""
    rows = _first_table(_effect_section(guide), _REASON_TABLE_HEADING)
    documented = [_token(row["reason"]) for row in rows]
    assert len(documented) == len(set(documented)), f"a reason is listed twice: {documented}"
    assert set(documented) == EFFECT_REASONS, (
        "the guide's effect reason table and EFFECT_REASONS have drifted; "
        f"documented-only={sorted(set(documented) - EFFECT_REASONS)}, "
        f"published-only={sorted(EFFECT_REASONS - set(documented))}"
    )


def test_no_cross_host_or_availability_wording_about_the_record(guide: str) -> None:
    """Neither the section nor any other guide paragraph about the record uses
    wording that would claim it spans hosts or survives its store."""
    section = _effect_section(guide)
    rest = guide.replace(section, "")
    about_the_record = [unit for unit in _units(rest) if any(cue in unit for cue in _RECORD_CUES)]
    offending = [
        _normalized(unit)[:160]
        for unit in _units(section) + about_the_record
        if _AVAILABILITY_WORDING.search(unit) or _HA.search(unit)
    ]
    assert not offending, f"the guide claims cross-host or availability behaviour for the record: {offending}"


def _rows_starting(guide: str, prefix: str) -> list[str]:
    return [line for line in guide.splitlines() if line.startswith(prefix)]


#: FROZEN: what the MCP row says to do after a lost settle, whole.
_LOST_SETTLE_RULE = (
    "After a lost settle, these rules come before that answer's own row. A deny that carries `state` "
    "`confirmed` or `rejected` means a settle landed: compare that state with the outcome you sent. If "
    "they match, the outcome is recorded. If they differ, do not settle again, do not fire under any "
    "key, and report the key and both outcomes. `effect_outcome_unknown` means no settle has landed yet: "
    "settle again with the outcome you sent, but report the key instead when that outcome is `rejected` "
    "and another caller of this server may hold the key. A begin that is admitted, or refused "
    "`effect_basis_stale`, means the key's record was lost: whichever outcome you sent, do not fire it "
    "again or begin the key again or under a new key; settle an admitted key with the outcome you know, "
    "and report the key. One rule comes before these, for a `rejected` outcome you sent that is recorded, "
    "or whose key's record was lost, when the begin before your settle answered `durable: false`: begin no key, a "
    "retry key included, until your user or host says the store is fixed, and then begin the first key. A "
    "second `commit_unconfirmed` stops: report the key."
)


def test_the_guide_never_reads_a_missing_record_or_a_lost_answer_as_safe_to_fire(guide: str) -> None:
    """A record lost since its begin answers not-found for an effect that may
    have run, and an ``effect_outcome_unknown`` answer is the key's record,
    not the caller's attempt. Each guide row and paragraph that covers either
    says so, so a caller reading the guide alone never fires twice."""
    service_row, mcp_row = _rows_starting(guide, "| `effect_not_found` |")
    assert "durable: false" in service_row and "may already have happened" in service_row
    for words in ("durable: false", "may already have fired", "under a new key", "report the key"):
        assert words in mcp_row, words
    (lost_answer,) = _rows_starting(guide, "| `commit_unconfirmed` | `begin_again` |")
    assert "it never means the effect did not fire" in lost_answer
    assert _LOST_SETTLE_RULE in lost_answer
    section = _normalized(_effect_section(guide))
    assert "so it never means the effect did not fire. After a lost settle, read the key" in section
    assert "never means the effect did not run. After a lost settle, read the key with `get_effect_record`" in section


def _first_python_block(section: str, heading: str) -> str:
    """The first ```python block under ``heading`` in ``section``."""
    body = _subsection(section, heading)
    assert "```python\n" in body, f"{heading!r} has no python example"
    return body.split("```python\n", 1)[1].split("\n```", 1)[0]


def _subsection(section: str, heading: str) -> str:
    """The body under ``heading`` in ``section``, up to the next ``###`` heading."""
    assert f"\n{heading}\n" in section, f"the effect-outcome record section has no {heading!r}"
    return section.split(f"\n{heading}\n", 1)[1].split("\n### ", 1)[0]


_OWNER_HEADING = "### The owner must outlive the caller's process"


def test_the_owner_section_keeps_one_identity_to_one_process_at_a_time(guide: str) -> None:
    """Two processes running at once under one identity settle each other's
    keys, and the record cannot tell them apart. The owner section says so,
    says when a restart may take the identity back, and says what a second
    worker handed the same job does instead."""
    owner = _normalized(_subsection(_effect_section(guide), _OWNER_HEADING))
    for words in (
        "One identity that begins keys is used by one process at a time.",
        "only once the earlier process is known to have stopped",
        "never a silence, a missed heartbeat or a timeout",
        "each worker that runs while another does takes its own slot name",
        "The rule holds while a reconciler is named too.",
        "the second worker begins under its own identity and the same key",
        "from the effect and the retry's number",
        "never from the worker or at random",
        "To settle the keys of a worker known to have stopped",
        "(#settling-a-key-rejected)",
    ):
        assert words in owner, words


def test_the_owner_section_lets_a_restarted_worker_settle_its_own_keys(guide: str) -> None:
    """A worker restarted under its slot identity settles the keys its earlier
    process began; only an owner whose identity nothing can present again
    needs a named reconciler. Saying a reconciler is the only way would
    contradict the restart rule and the refusal rows."""
    owner = _normalized(_subsection(_effect_section(guide), _OWNER_HEADING))
    restart = (
        "A worker restarted under its slot identity settles the keys its earlier"
        " process began, once that process is known to have stopped."
    )
    assert restart in owner
    assert (
        "To settle the keys of a worker known to have stopped whose identity nothing"
        " can present again" in owner
    )
    assert owner.index(restart) < owner.index("name a reconciler (see")


_MCP_EFFECT_TOOLS_LEAD = "**Effect tools: `swg_effect_begin` and `swg_effect_settle`.**"


def _paragraph_starting(text: str, lead: str) -> str:
    """The one paragraph of ``text`` that starts with ``lead``, normalized."""
    (paragraph,) = [unit for unit in re.split(r"\n\s*\n", text) if unit.startswith(lead)]
    return _normalized(paragraph)


_MCP_BEGIN_ANSWER_LEAD = "A begin the coordinator admits answers"


def test_the_mcp_begin_answer_paragraph_says_not_to_fire_on_a_record_that_is_not_durable(guide: str) -> None:
    """Pinned whole, so no sentence telling an agent to fire on ``durable``
    ``false``, or to settle before it looked at the target, passes."""
    assert _paragraph_starting(guide, _MCP_BEGIN_ANSWER_LEAD) == (
        "A begin the coordinator admits answers `key`, `state` (`unknown`) and `durable`, and never "
        "`ok`: fire only after such an answer, and only when `durable` is `true`. On `durable` `false` "
        "do not fire: the record would not survive a coordinator restart, so a store that admits the key "
        "may have lost an earlier attempt under it. Look for the effect at its target first, whatever "
        "key it went under: settle `confirmed` if it is there, `rejected` only if the target shows it "
        "did not happen and cannot still happen, and when you cannot tell, leave the key `unknown` and "
        "report it to your user or host. After a `rejected` settle, stop: tell them that the effect was "
        "not fired and that this coordinator's store does not keep effect records across a restart. "
        "Begin the effect again only when they say the store is fixed, and then from its first key: the "
        "fixed store may have lost these records, and only `effect_key_rejected` moves a begin on to the "
        "next retry key. When you could not tell, do not begin it again, on a fixed store either, until "
        "they say that it did not happen and cannot still happen. Even an admitted begin with `durable` "
        "`true` is not fired when you already fired the effect under that key or sent a settle for it, "
        "since its record was lost (a `rejected` one sent after `durable` `false` no longer counts once "
        "they say that the store is fixed), nor in three more cases: it is a retry key, and you do not know that "
        "the key before it was settled `rejected`; you fired the effect before, for the same date or "
        "release if it recurs, under another key or with no key, and have neither found nor been told "
        "that it did not happen and cannot still happen; or an earlier begin of it answered `durable` "
        "`false` and you still cannot tell whether it happened. Report the keys instead. Fire on no "
        "other answer, whether or not it says so. A begin refused because of the key's record, or "
        "because an input moved, carries `key`, `state` when the key has a record, and on "
        "`effect_basis_stale` the `stale_members` as passed; any other deny may carry none of these. "
        "Every deny carries a `next_step`. When a begin or settle meets a refusal the other tools share "
        "(`coordinator_unavailable`, `internal_error`, a caller-principal refusal, or `invalid_path` for "
        "a basis path), that step first says not to fire the effect. A settle answers `key` and the "
        "settled `state`. A basis path that is a link inside the workspace names the file it links to, "
        "the one `swg_read` reads through it, and `stale_members` still lists the path as you passed it."
    )


_KEY_NAMING_SENTENCE = (
    "The key names this one effect, with the date or release it is for if the effect recurs, never the "
    "agent or the attempt, so that every agent given the same step uses the same key. Every retry starts from "
    "that key too: pass it on with the step."
)
#: FROZEN: the MCP row for an input outside its bounds, whole.
_INPUT_INVALID_ROW = (
    "| `effect_input_invalid` | `fix_input` | `input` names the input outside its bounds; the deny never "
    "repeats its value. Nothing was recorded: fix it and send the call again. When no `swg_read` returned "
    "the version `0` you sent, read the path, decide again from what it returns, and begin again with that. An "
    "input that `swg_read` "
    "returned at version `0` is not managed: do not change its version or leave it out, but report it. For a "
    "settle, do not fire the effect again, and send `settled_as` as exactly `confirmed` or `rejected`. When it names `key` "
    "and that key is a retry key or one you were given, report it and do not shorten it: the shorter key "
    "is another key, so its begin is admitted |"
)
#: FROZEN: the same refusal's row in the table for library and HTTP callers, whole.
_LIBRARY_INPUT_INVALID_ROW = (
    "| `effect_input_invalid` | raised by begin, settle or read | an input is outside its bounds (see "
    "[Input bounds](#input-bounds)); `input_name` names it, and the message never repeats the value | fix that "
    "input, but when it is a `key` and that key is a retry key or one you were given, report it and do not shorten "
    "it: the shorter key is another key, so its begin is admitted and the effect can fire twice (see [The owner "
    "must outlive the caller's process](#the-owner-must-outlive-the-callers-process)) |"
)
#: FROZEN: the MCP row for a settle that a named reconciler alone may make, whole.
_RECONCILER_ONLY_ROW = (
    "| `effect_reconciler_only` | `stop_and_report` | the workspace names a reconciler, which settles every key: "
    "report the key, and begin it again only once you are told that it is settled |"
)
#: FROZEN: the MCP row for a key settled ``rejected``, whole.
_KEY_REJECTED_ROW = (
    "| `effect_key_rejected` | `new_key` | the effect did not happen under this key, which stays spent. If you "
    "fired it and have not found, or been told by your user or host, that it did not happen and cannot still "
    "happen (a timeout is not proof), the record may be wrong: do not fire it again under any key, and report the "
    "key. Otherwise begin it again under its next retry key: the effect's first key plus `/2` for the first retry, "
    "then `/3` (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)). "
    "Report a retry key that would be over 255 bytes, never shorten it |"
)


def test_the_guide_spells_a_retry_key_the_same_way_wherever_it_names_one(guide: str) -> None:
    """The first key carries no retry number and the first retry takes ``/2``.
    The owner section, the MCP paragraph and the MCP row each say so: one
    that said ``/1``, or left the number out, would give two workers retrying
    one job two keys, and both would fire. So would a number taken from a
    delivery count: ``/2`` is admitted while the first key is ``unknown``."""
    owner = _normalized(_subsection(_effect_section(guide), _OWNER_HEADING))
    tools = _paragraph_starting(guide, _MCP_EFFECT_TOOLS_LEAD)
    (row,) = _rows_starting(guide, "| `effect_key_rejected` | `new_key` |")

    assert (
        "The effect's first key carries no retry number, the first retry adds `/2`, as in "
        "`billing/invoice-0042/charge/2`, and the next adds `/3` in its place. Only once the effect's latest key "
        "is settled `rejected` does a retry take a new key, so the number never follows a queue's delivery count "
        "or a worker's own attempts: a job delivered again starts from the effect's first key."
    ) in owner
    assert (
        "Choose a new effect's first key of at most 250 bytes, so that its retry keys fit the 255-byte limit. "
        "Never shorten a key already in use: the shorter key is another key, so its begin is admitted and the "
        "effect can fire twice. A retry key that does not fit is refused `effect_input_invalid`: report it, and "
        "do not shorten it either."
    ) in owner
    assert len("k" * 250 + "/9999") == EFFECT_KEY_MAX_BYTES
    assert _KEY_NAMING_SENTENCE in tools
    assert (
        "Only once the effect's latest key is settled `rejected` does a retry take a new one: the effect's "
        "first key plus `/2` for the first retry, and `/3` in its place for the next"
    ) in tools
    assert row == _KEY_REJECTED_ROW
    assert _rows_starting(guide, "| `effect_reconciler_only` | `stop_and_report` |") == [_RECONCILER_ONLY_ROW]
    assert _rows_starting(guide, "| `effect_input_invalid` | `fix_input` |") == [_INPUT_INVALID_ROW]
    assert _rows_starting(guide, "| `effect_input_invalid` | raised by") == [_LIBRARY_INPUT_INVALID_ROW]
    assert _OWNER_LINK in tools and _OWNER_LINK in row


def test_the_guide_sends_an_unanswered_begin_or_settle_again_unchanged_once(guide: str) -> None:
    """A host's timeout gives no refusal to follow. A new key would record a
    second effect, and resending for ever never ends."""
    assert (
        "A begin or settle that gets no answer at all, as when the host's timeout ends the call, is sent again "
        "unchanged, once, never under another key; if that gets no answer either, report the key."
    ) in _paragraph_starting(guide, _MCP_EFFECT_TOOLS_LEAD)


def test_each_route_to_the_record_says_who_shares_one_owner(guide: str) -> None:
    """Over HTTP the owner is the session, in a volume it is the volume's
    session, and through the MCP server it is the server's. Each place says
    which callers that makes one owner, and what to run instead."""
    section = _normalized(_effect_section(guide))
    assert "Every process or subagent that posts as one `session_id` is one owner" in section
    assert "Every thread or task that calls one volume acts as that one owner" in section
    assert "Give each worker that may begin keys while another runs its own `CoherentVolume`" in section
    tools = _paragraph_starting(guide, _MCP_EFFECT_TOOLS_LEAD)
    assert "Every agent that calls one server's effect tools, a subagent included, shares that owner" in tools
    assert "run one server for each agent that begins keys while another does" in tools
    assert "(#settling-a-key-rejected)" in tools


_REJECTED_HEADING = "### Settling a key `rejected`"
_RECONCILER_HEADING = "### Naming a reconciler"
_EVIDENCE_HEADING = "### Evidence"
_REJECTED_LINK = "(#settling-a-key-rejected)"
_OWNER_LINK = "(#the-owner-must-outlive-the-callers-process)"


def test_the_rejected_rule_is_stated_once_in_full(guide: str) -> None:
    """A lookup that finds nothing proves nothing while a process that may
    fire the key still runs, or a call already sent can still land. The guide
    states that rule once, under its own heading, with the branch for a
    caller who cannot tell."""
    rule = _normalized(_subsection(_effect_section(guide), _REJECTED_HEADING))
    for words in (
        "only when its effect did not happen and cannot still happen",
        "no process that may still fire the key is running and no call already sent can still land",
        "A worker that is paused or slow, a job still in a queue and a provider that applies a call late",
        "leave the key `unknown`, do not fire the effect under this key or any other, and escalate",
    ):
        assert words in rule, words


def test_the_reconciler_settles_rejected_only_on_evidence_a_worker_stopped(guide: str) -> None:
    """A key on the reconciler's list may belong to a worker that is still
    running. The reconciler's section says what counts as evidence that the
    worker can no longer fire it, and what does not."""
    reconciler = _normalized(_subsection(_effect_section(guide), _RECONCILER_HEADING))
    for words in (
        "including the keys of workers known to have stopped before they settled",
        "may belong to a worker that is still running, paused or slow",
        "a key's `begun_at` age and a worker's silence are not evidence",
        "that entry is evidence that this worker cannot still fire the key",
        _REJECTED_LINK,
    ):
        assert words in reconciler, words
    assert "workers that died" not in reconciler


def test_every_refusal_that_sends_a_reader_to_settle_follows_both_rules(guide: str) -> None:
    """The settle call, the refusal rows, the stuck-key advice, the evidence
    rule, the store switch and the MCP row each tell a reader to settle a key.
    None of them lets a caller settle as an owner that may still be running,
    or settle `rejected` on a lookup alone."""
    section = _effect_section(guide)
    settle = _paragraph_starting(section, "**Settle.**")
    assert "the effect was not applied and cannot still be" in settle and _REJECTED_LINK in settle
    (unknown_row, mcp_unknown_row) = _rows_starting(guide, "| `effect_outcome_unknown` |")
    assert _REJECTED_LINK in unknown_row and _OWNER_LINK in unknown_row
    assert "a paused or slow worker, or a call already sent, can still make it happen" in unknown_row
    assert "A caller that did not begin the key leaves it to its owner" in unknown_row
    assert "settle the key as its owner" not in unknown_row
    (not_owner_row,) = _rows_starting(guide, "| `effect_not_owner` | settle |")
    assert "leave the key to its owner. Once the owner is known to have stopped" in not_owner_row
    assert "settle with the identity that began the key" not in not_owner_row
    (settled_row,) = _rows_starting(guide, "| `effect_already_settled` | settle |")
    assert "When the state is not the one you sent, do not settle again" in settled_row
    stuck = _paragraph_starting(section, "**A stuck `unknown` key.**")
    assert "If it did not, settle `rejected`, and begin the next attempt under a new key" not in stuck
    assert "Settle `rejected` only if it did not happen and cannot still happen" in stuck
    evidence = _normalized(_subsection(section, _EVIDENCE_HEADING))
    assert "it is proof only once nothing can still fire the key" in evidence
    switch = _paragraph_starting(guide, "Effect-outcome records stay in the store that took them")
    assert "settle each key that is still `unknown` once the worker that began it is known to have stopped" in switch
    assert _REJECTED_LINK in switch
    assert mcp_unknown_row.startswith("| `effect_outcome_unknown` | `reconcile` |")
    assert "do not begin the key again until you are told that it is settled, and do not change" in mcp_unknown_row
    assert "another caller of this server, or another attempt of the same session, may hold the key" in mcp_unknown_row
    assert mcp_unknown_row.endswith(
        "when another caller of this server may hold the key, a reconciler is named, or you cannot tell, "
        "report the key instead |"
    )
    (mcp_settled_row,) = _rows_starting(guide, "| `effect_already_settled` | `check_state` |")
    assert "if it is not the outcome you sent, do not settle again, and report the key" in mcp_settled_row


def test_the_headline_example_sends_a_timed_out_call_to_the_rejected_rule(guide: str) -> None:
    """A call that timed out may still land, so the example's comment on the
    timeout points at the rule, not at a bare settle."""
    example = _normalized(_first_python_block(_effect_section(guide), _EXAMPLE_HEADING))
    assert "may still land" in example and "#settling-a-key-rejected" in example
    assert "reconcile, then settle" not in example


def test_the_headline_example_names_one_worker_slot(guide: str) -> None:
    """The identity a reader copies from the example names one worker slot,
    run by one process at a time, never a role a pool of workers would share."""
    example = _first_python_block(_effect_section(guide), _EXAMPLE_HEADING)
    (name,) = re.findall(r'uuid\.uuid5\(uuid\.NAMESPACE_URL, "([^"]+)"\)', example)
    assert "slot" in name
    assert "one process at a time" in _normalized(example)


def test_the_headline_example_runs_and_records_each_input_with_its_registration(
    guide: str, tmp_path: Path
) -> None:
    """The example runs as written on the durable store, and the basis member
    it records carries the registration its input was read under: a member
    without one cannot see its input deleted and registered again at the same
    path and version, so the example a reader copies must not be that form."""
    example = _first_python_block(_effect_section(guide), _EXAMPLE_HEADING)
    charges: list[str] = []
    proofs: dict[str, str] = {}

    def charge(_payload: str, *, idempotency_key: str) -> SimpleNamespace:
        charges.append(idempotency_key)
        return SimpleNamespace(id="ch_0042", status="succeeded")

    with SqliteArtifactRegistry(tmp_path / "guide-example.db") as registry:
        service = CoordinatorService(registry)
        invoice = service.register_artifact(
            name="billing/invoice-0042.md", content="v1", content_hash=compute_content_hash("v1")
        )
        namespace: dict[str, object] = {
            "service": service,
            "invoice_id": invoice.id,
            "provider": SimpleNamespace(charge=charge),
            "store_proof": proofs.__setitem__,
        }
        exec(compile(example, "docs/guide.md effect example", "exec"), namespace)  # noqa: S102
        read = service.basis_member(invoice.id)

    record = namespace["record"]
    assert isinstance(record, EffectRecord)
    assert record.state == EFFECT_STATE_CONFIRMED
    assert charges == [record.key]
    (member,) = record.basis
    assert member.registration is not None
    assert (member.path, member.version, member.registration) == (
        read.member.path,
        read.member.version,
        read.member.registration,
    )


_BASIS_LEAD = "`basis` takes 1 to 64 inputs"
_WRITE_CHECKS_LEAD = "**What `swg_write` checks.**"


def test_the_guide_gives_a_basis_its_bounds_and_an_unmanaged_input_to_the_user(guide: str) -> None:
    """Pinned whole: an agent told only that version 0 is refused drops the
    input and is admitted on a decision nobody checked."""
    assert _paragraph_starting(guide, _BASIS_LEAD) == (
        "`basis` takes 1 to 64 inputs, each file once, each with the version `swg_read` returned. An "
        "agent whose decision read nothing calls `swg_read` on the managed file the step depends on and "
        "passes that. When there is none, it reports that and asks which managed file to pass, since an "
        "empty basis is refused. A file that reads at version `0` is not managed: no begin accepts it "
        "and no `swg_gate` confirms it, so the agent reports it, and leaves it out of both only if its "
        "user or host says to."
    )


def test_the_guide_lists_each_write_that_is_not_checked(guide: str) -> None:
    """The writes ``tests/mcp/test_what_a_write_checks.py`` shows admitted over
    a change, each named in the guide, with the rule that keeps the change."""
    assert _paragraph_starting(guide, _WRITE_CHECKS_LEAD) == (
        "**What `swg_write` checks.** The `stale_view` check compares the file with what this server "
        "process last read or wrote, for all the agents that call it together. So a write is not refused "
        "for a change another caller of the same server made, and may not be for one that caller has "
        "reacquired since. Two callers that write one managed file use `swg_write_cas`, which refuses "
        "the second. Right before you `swg_write` an existing file, `swg_read` or `swg_reacquire` it and "
        "build the content from what that returns, never from an older read. The write can erase another "
        "writer's change with no `stale_view` when:"
    )
    listed = _normalized(guide.split(_WRITE_CHECKS_LEAD, 1)[1].split("The other refusals below", 1)[0])
    for case in ("has not read or written the file since it started", "own file tools", "before the server restarted",
                 "`file_not_found`", "is not managed", "deleted since the read"):
        assert case in listed, case
    # Counted, not ``not in``: pytest would diff the whole guide to explain that failure.
    assert _normalized(guide).count("caught at the next tool call") == 0, "true only of a file the server had read"


def test_the_guide_says_what_help_and_a_lost_reader_leave_on_stdout(guide: str) -> None:
    """``tests/test_action_lookback.py`` runs each case. A script that keeps
    stdout after exit 1 may keep the start of a report."""
    (zero,) = _rows_starting(guide, "| `0` | The report was written, whatever the counts")
    (one,) = _rows_starting(guide, "| `1` | Internal error. stderr names only the error's type, and stdout is empty")

    assert "`-h` and `--help` also exit `0`, even when stdout cannot take the help text" in zero
    assert "a reader that left may already hold the start of the report" in one
    assert "On any exit but `0`, discard whatever the command wrote to stdout." in guide


_WITH_A_KEY_HEADING = "#### With a key"
_NOT_DURABLE_ROW = "| admitted a record that would not survive a coordinator restart"
_HELD_RECORDED_ROW = "| `recorded` | the key has a record."
def _with_a_key(guide: str) -> str:
    """The API reference's keyed ``gate()`` subsection, up to the next heading."""
    assert f"\n{_WITH_A_KEY_HEADING}\n" in guide, "the guide has no keyed gate() subsection"
    body = guide.split(f"\n{_WITH_A_KEY_HEADING}\n", 1)[1]
    return re.split(r"\n#{2,4} ", body, maxsplit=1)[0]


# The words both admission rows share, frozen here, so a change inside them
# fails each pin below.
_LOOK_AT_THE_TARGET_FIRST = (
    "look for the effect at its target, whatever key it went under, before any settle: settle "
    "`confirmed` if it is there, `rejected` only if the target shows it did not "
    "happen and cannot still happen (see [Settling a key `rejected`](#settling-a-key-rejected)), "
    "and when you cannot tell, leave the key `unknown`, do not run the effect, "
    "with a key or without one, on this store or another, and report the key. "
    "The named reconciler settles it when one is named, this volume otherwise."
)


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [
        (
            _NOT_DURABLE_ROW,
            "| admitted a record that would not survive a coordinator restart (`durable` false; see "
            "[Durable and in-memory admissions](#durable-and-in-memory-admissions)) | `recorded` | the "
            "`EffectBeginAdmitted` | this call began the record, and the effect did not run. A store that "
            f"admits the key may have lost an earlier attempt under it, so {_LOOK_AT_THE_TARGET_FIRST} Only after a `rejected` settle, re-decide under a "
            "new key on a durable store: every admission here is non-durable |",
        ),
        (
            _HELD_RECORDED_ROW,
            "| `recorded` | the key has a record. When `begin_outcome` is an `EffectBeginAdmitted`, this call "
            "began it and the effect did not run. A store that admits a held member, such as one restored "
            "from an older copy, may have lost an earlier attempt under the key, so "
            f"{_LOOK_AT_THE_TARGET_FIRST} Only after a `rejected` settle, reacquire, "
            "re-decide and use a new key; when the admission's `durable` is false, use it on a durable "
            "store: every admission on this one is non-durable. When it is an `EffectBeginRefused`, follow "
            "that reason's row |",
        ),
    ],
    ids=["not-durable", "admitted-under-a-hold"],
)
def test_a_keyed_admission_the_effect_did_not_run_under_is_reconciled_at_the_target_first(
    guide: str, prefix: str, expected: str
) -> None:
    """A begin admitted without durability, or under a HOLD, is this call's
    record, and the effect did not run. The store that admitted it may have
    lost an earlier attempt that fired, so each row sends a reader to the
    target before any settle, and to a new key only after a ``rejected``
    one. Pinned whole, so no settle can be added to either row."""
    (row,) = _rows_starting(_with_a_key(guide), prefix)

    assert row == expected


_LAZY_EFFECT_LEAD = "`effect` must do its work when called."


def test_the_keyed_gate_says_what_it_ends_of_a_lazy_effect_and_what_may_still_run(guide: str) -> None:
    """Pinned whole: what ``gate()`` ends of a lazy object, what it cannot
    end, and how to settle after either, so neither an absolute ("never
    runs") nor a settle that skips the wait passes."""
    assert _paragraph_starting(_with_a_key(guide), _LAZY_EFFECT_LEAD) == (
        "`effect` must do its work when called. A coroutine, generator or async "
        "generator function is refused with `TypeError` before anything is read, "
        "so no key is begun. A plain function that returns a coroutine, a "
        "generator, an async generator or another awaitable was called after the "
        "begin: `gate()` ends what it returned where it can and raises "
        "`TypeError`. A coroutine, generator or async generator nothing has "
        "started runs none of its body, not even later from a reference the "
        "function kept. One that was started gets `GeneratorExit` "
        "at each point its cleanup stops, up to eight times in all, so its cleanup "
        "ends inside `gate()` but need not complete. `gate()` can end only what it "
        "can close: an object another thread or task is running or that has a "
        "step in flight, one whose cleanup still catches `GeneratorExit` after the "
        "eighth, or an awaitable with only `__await__` may run more after `gate()` "
        "raised. The `TypeError` then says it may still be running, with the "
        "error that stopped the close as its `__cause__` if one did. When nothing "
        "else runs such an object, the code that handles its next `GeneratorExit` "
        "runs when its last reference goes, which can be when the caller drops "
        "the error, or later. So before you settle, make sure it cannot run: join "
        "the thread or await the task that runs it, leave the handler that caught "
        "the error, and drop every reference to the object and to the error. Work "
        "the object or its cleanup handed to a task, a thread or an executor runs "
        "on either way, and so can an inner coroutine the effect awaited and also "
        "kept a reference to. A future or a task, anything `asyncio.isfuture` "
        "accepts, is not refused, since its work is already on its way; any other "
        "awaitable handle, such as another framework's future, is refused as one "
        "that may still be running. A lazy object that is not awaitable, such as "
        "an iterator that is not a generator, is not seen, and a task that was "
        "driving a coroutine the function returned fails or stays pending once "
        "`gate()` ends it. The function, and the object while `gate()` ended it, "
        "may have done work, so the record stays `unknown`: settle it by what the "
        "effect's target shows, as any other `unknown` record, `rejected` only if "
        "the target shows it did not happen and cannot still happen."
    )


def test_the_keyed_gate_subsection_tells_a_reader_to_branch_on_the_answer(guide: str) -> None:
    """``recorded`` covers a record this call began and one an earlier
    attempt holds, so the subsection says never to settle from ``key_state``
    alone, gives the admit table a ``begin_outcome`` column, and names both
    answer types in the HOLD's ``recorded`` row."""
    subsection = _with_a_key(guide)
    assert "Never choose a settle from `key_state` alone" in subsection
    assert "| The begin | `key_state` | `begin_outcome` | What to do |" in subsection
    (held_row,) = _rows_starting(subsection, _HELD_RECORDED_ROW)
    assert "`EffectBeginAdmitted`" in held_row and "`EffectBeginRefused`" in held_row
