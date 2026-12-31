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

import ast
import dataclasses
import inspect
import re
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccs.adapters.coherent_volume import CoherentVolume
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core import exceptions as exceptions_module
from ccs.core import types as types_module
from ccs.core.exceptions import EFFECT_REASONS
from ccs.core.hashing import compute_content_hash
from ccs.core.types import (
    EFFECT_KEY_MAX_BYTES,
    EFFECT_STATE_CONFIRMED,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectRecord,
)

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


def test_the_owner_section_keeps_one_identity_to_one_worker_at_a_time(guide: str) -> None:
    """Two workers running at once under one identity settle each other's
    keys, and the record cannot tell them apart. Two threads of one process
    are two workers: a rule that names processes alone lets one of them settle
    ``rejected`` a key the other is still firing. The owner section says so,
    says when a restart may take the identity back, and says what a second
    worker handed the same job does instead."""
    owner = _normalized(_subsection(_effect_section(guide), _OWNER_HEADING))
    for words in (
        "One identity that begins keys is used by one worker at a time: one process, thread or task.",
        "Two workers running at once under one identity, in one process or in two, settle each other's keys",
        "only once the earlier one is known to have stopped",
        "seeing the thread or task end with nothing it started still running",
        "never a role, a pool of processes or a thread pool",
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
        "key it went under: settle `confirmed` if it is there and was applied, `rejected` only if the target "
        "shows it did not happen and cannot still happen (see [Settling a key "
        "`rejected`](#settling-a-key-rejected)), and when you cannot tell, leave the key `unknown` and "
        "report it to your user or host. After a `rejected` settle, stop: tell them that the effect was "
        "not fired and that this coordinator's store does not keep effect records across a restart. "
        "Begin the effect again only when they say the store is fixed, and then from its first key: the "
        "fixed store may have lost these records, and only `effect_key_rejected`, or a refusal's own "
        "`next_step`, moves a begin on to the next retry key. When you could not tell, do not begin it again, on a "
        "fixed store either, until they say that it did not happen and cannot still happen. Even an admitted begin "
        "with `durable` "
        "`true` is not fired when you already fired the effect under that key or sent a settle for it, "
        "since its record was lost (a `rejected` one sent after `durable` `false` no longer counts once "
        "they say that the store is fixed), nor in three more cases: it is a retry key, and you do not know that "
        "the key before it was settled `rejected`; you fired the effect before, for the same date or "
        "release if it recurs, under another key or with no key, and have neither found nor been told "
        "that it did not happen and cannot still happen; or an earlier begin of it answered `durable` "
        "`false` and you still cannot tell whether it happened. Report the keys instead. Fire on no "
        "other answer, whether or not it says so. A begin refused because of the key's record, or "
        "because an input moved or has no `owner_generation`, carries `key`, `state` when the key has a "
        "record, and on `effect_basis_stale` the `stale_members` as passed; any other deny may carry none "
        "of these. "
        "Every deny carries a `next_step`. When a begin or settle meets a refusal the other tools share "
        "(`coordinator_unavailable`, `internal_error`, a caller-principal refusal, or `invalid_path` for "
        "a basis path, whose `detail` names the path), that step first says not to fire the effect. A settle answers "
        "`key` and the settled `state`. A basis path that is a link inside the workspace names the file it links to, "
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
    "settle, do not fire the effect again, and send `settled_as` as exactly `confirmed` or `rejected`. When it names "
    "`key` and that key is a retry key or one you were given, report it and do not shorten it: the shorter key "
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
    "do not fire the effect under any key, report the key, begin it again only once you are told that it is settled, "
    "and then fire only as that begin answers |"
)
#: FROZEN: the same refusal's row for library and HTTP callers, whole.
_LIBRARY_KEY_REJECTED_ROW = (
    "| `effect_key_rejected` | begin | the key is settled `rejected` with this digest: the effect did not happen, "
    "and the key stays spent | to try the effect again, begin it under its next retry key: the effect's first key "
    "plus `/2` for the first retry, then `/3` in its place (see [The owner must outlive the caller's "
    "process](#the-owner-must-outlive-the-callers-process)). When that begin is refused too, follow the row of its "
    "`reason` |"
)
#: FROZEN: what a begin with other payload bytes on a settled key means, whole.
_LIBRARY_PAYLOAD_MISMATCH_ROW = (
    "| `effect_payload_mismatch` | begin | the key is settled with another digest: it names another effect, or the "
    "same one with other payload bytes | do not fire under this key. Other payload bytes alone do not make it "
    "another effect, and only another effect takes a key of its own. For a retry of the recorded effect, read the "
    "record: `confirmed` means that it is done, and `rejected` that the retry begins the effect's next retry key "
    "(see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)). When you "
    "cannot tell which it is, do not fire, and report the key |"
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


_STUCK_KEY_LEAD = "**A stuck `unknown` key.**"
_KEYS_HEADING = "### Keys"


def test_the_library_part_of_the_guide_never_leaves_a_retry_key_to_the_reader(guide: str) -> None:
    """Two workers told only "a new key" derive two keys for one retry, and
    both are admitted. Each place spells the key or points at the rule."""
    section = _effect_section(guide)
    places = {
        "and only then begin the next attempt, under the effect's next retry key (see": _paragraph_starting(
            section, _STUCK_KEY_LEAD
        ),
        "lets the next attempt begin, under the effect's next retry key (see": _normalized(
            _subsection(section, _REJECTED_HEADING)
        ),
        "a `rejected` key stays spent, and a new attempt takes the effect's next retry key (see": _normalized(
            _subsection(section, _KEYS_HEADING)
        ),
    }

    assert _rows_starting(guide, "| `effect_key_rejected` | begin |") == [_LIBRARY_KEY_REJECTED_ROW]
    assert _rows_starting(guide, "| `effect_payload_mismatch` | begin |") == [_LIBRARY_PAYLOAD_MISMATCH_ROW]
    for words, place in places.items():
        assert words in place and _OWNER_LINK in place, words
    whole = _normalized(guide)
    for words in (
        "begin it under a new key |", "next attempt under a new key", "attempt begin under a new key",
        "a new attempt takes a new key", "re-decide under a new key", "re-decide and use a new key",
    ):
        assert words not in whole, words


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
    """A lookup that finds nothing proves nothing while a worker that may
    fire the key still runs, a call already sent can still land, or the lookup
    can miss a write the target has applied. The guide states that rule once,
    under its own heading, with the branch for a caller who cannot tell."""
    rule = _normalized(_subsection(_effect_section(guide), _REJECTED_HEADING))
    for words in (
        "only when its effect did not happen and cannot still happen",
        "A lookup that finds nothing is proof only when no worker (a process, thread or task) that may still "
        "fire the key is running, no call already sent can still land, and the lookup shows every write the "
        "target has applied. A search or a list that can lag behind is no proof.",
        "A worker that is paused or slow, a job still in a queue and a provider that applies a call late",
        "leave the key `unknown`, do not fire the effect under this key or any other, and escalate",
        "When all you have is a lookup that found nothing and can lag behind, you cannot tell.",
    ):
        assert words in rule, words


def test_a_call_the_target_only_accepted_settles_the_key_neither_way(guide: str) -> None:
    """A call a target has queued can fail, and then a key settled
    ``confirmed`` names an effect that never happened and nobody tries again.
    It can also still happen, so ``rejected`` is wrong too."""
    rule = _normalized(_subsection(_effect_section(guide), _REJECTED_HEADING))
    (row,) = _rows_starting(guide, "| `effect_outcome_unknown` | begin |")

    assert (
        "A call the target has only accepted or queued settles the key neither way: it can still happen, and it "
        "can still fail. Settle `confirmed` only once the target shows that it applied the call."
    ) in rule
    assert "`confirmed` if it happened, not when the provider has only accepted or queued it" in row


#: FROZEN: the rule on firing after a settle, whole: a softer word in it lets
#: one worker fire beside the next key's worker.
_NEVER_FIRE_AFTER_A_SETTLE = (
    "**Once you have asked to settle a key, never fire its effect under that key**, whatever the answer: a settled "
    "record, a refusal, an error or none. A settle whose answer was lost may have landed or may still land, and "
    "once the key is `rejected`, another worker can begin the next retry key and fire the effect too. Neither a "
    "later read of the key nor a later begin of it changes that. To fire the effect after all, first get the key "
    "settled `rejected`: after a lost answer, read the key, and settle it again if it reads `unknown`. Then "
    "begin the next retry key. One case differs: when the begin of the effect's latest key answered `durable` "
    "`False`, start again from the effect's first key after the `rejected` settle, on a store that keeps its records "
    "(see [Durable and in-memory admissions](#durable-and-in-memory-admissions)). These rules hold for the key's owner and for a "
    "reconciler alike."
)


@pytest.mark.parametrize(
    ("lead", "never_again"),
    [
        ("- **An answer that may have landed is never `ok: true`.**", "never fire the effect under that key"),
        ("- `CommitUnconfirmed` when the begin or settle may have landed.", "never run the effect under that key"),
    ],
    ids=["http", "volume"],
)
def test_a_worker_that_asked_to_settle_a_key_never_fires_under_it_again(
    guide: str, lead: str, never_again: str
) -> None:
    """A worker that begins, settles ``rejected`` before it fires, loses the
    answer and then fires does so beside the next key's worker. The rule is
    stated under its own heading, and each route's lost-settle advice says
    that reading the key does not lift it."""
    section = _effect_section(guide)
    (bullet,) = [_normalized(unit) for unit in re.split(r"\n(?=- )|\n\s*\n", section) if unit.startswith(lead)]

    assert _NEVER_FIRE_AFTER_A_SETTLE in _normalized(_subsection(section, _REJECTED_HEADING))
    assert (
        f"before settling again, and {never_again}, whatever state the read shows: the settle may have landed or "
        "may still land (see [Settling a key `rejected`](#settling-a-key-rejected))"
    ) in bullet
    assert "the record was lost, never that the effect did not" in bullet


def test_a_client_that_got_no_answer_does_not_fire(guide: str) -> None:
    """A client whose own request timed out gets no ``commit_unconfirmed`` to
    follow, so the guide says that silence means the same."""
    assert (
        "do not fire. No answer at all, as when your own request times out, means the same."
    ) in _normalized(_effect_section(guide))


def test_the_keyed_gate_says_that_one_volume_is_one_owner(guide: str) -> None:
    """A thread pool that calls ``gate()`` on one volume settles each other's
    keys, which the paragraph on who settles has to say."""
    assert (
        "Every thread or task that calls `gate()` with one volume acts as that one owner, so give each worker that "
        "may begin keys while another runs its own volume"
    ) in _normalized(_with_a_key(guide))


def test_a_key_admitted_without_a_durable_record_starts_again_from_the_first_key(guide: str) -> None:
    """A durable store has no record of a key begun on one that keeps none.
    A retry key begun there and another worker's first key would both be
    admitted, so every place that sends a reader there names the first key.
    The rule on switching stores leaves that key free only when it is the
    effect's latest: a later key may have been fired and confirmed."""
    whole = _normalized(guide)
    assert (
        "and after it, begin no key the old store holds. One case differs: an effect whose latest key there was "
        "admitted with `durable` `False` and is settled `rejected` starts again on the new store from its first key."
    ) in whole
    assert (
        "After the `rejected` settle of the effect's latest key, when its begin answered `durable` `False`, the "
        "retry starts again from the first key instead, on a store that keeps its records (see [Settling a key "
        "`rejected`](#settling-a-key-rejected))."
    ) in _normalized(_subsection(_effect_section(guide), _OWNER_HEADING)), "every retry link lands there"
    for place in (_NOT_DURABLE_ROW, _HELD_RECORDED_ROW):
        (row,) = _rows_starting(_with_a_key(guide), place)
        assert "first key on a durable store: every admission" in row


def test_only_the_admitted_worker_retries_a_key_that_was_not_durable(guide: str) -> None:
    """Two workers that read the first-key rule differently begin two keys on
    the new store, and both are admitted. No answer but the admission says
    which case it is, so the guide names the one worker that may retry, and
    what to do once that worker is gone."""
    for answer in (EffectBeginRefused, EffectRecord):
        assert "durable" not in {field.name for field in dataclasses.fields(answer)}
    assert "durable" in {field.name for field in dataclasses.fields(EffectBeginAdmitted)}
    assert (
        "starts again on the new store from its first key. Only the worker whose begin was admitted can tell that "
        "this is the case: neither a refusal nor the record says whether the key was durable. Let that worker alone "
        "retry the effect, because two workers that choose differently begin two keys, and both effects can run. "
        "When that worker is gone and nobody knows what its begin answered, do not fire the effect, and report the "
        "key."
    ) in _normalized(guide)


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
    used by one worker at a time, never a role a pool of workers would share.
    Every thread of the module shares the example's constant, so its comment
    names threads and tasks too."""
    example = _first_python_block(_effect_section(guide), _EXAMPLE_HEADING)
    (name,) = re.findall(r'uuid\.uuid5\(uuid\.NAMESPACE_URL, "([^"]+)"\)', example)
    comments = _normalized(example.replace("\n# ", " "))
    assert "slot" in name
    assert "used by one worker (a process, thread or task) at a time" in comments
    assert "it has only accepted or queued can still fail, so leave that key unknown" in comments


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
        "`basis` takes 1 to 64 inputs, each file once, each with the version and `owner_generation` one "
        "`swg_read` returned. An agent whose decision read nothing calls `swg_read` on the managed file the "
        "step depends on and passes that. When there is none, it reports that and asks which managed file to pass, "
        "since an empty basis is refused. A file that reads at version `0` is not managed: no begin accepts it "
        "and no `swg_gate` confirms it, so the agent reports it, and leaves it out of both only if its "
        "user or host says to."
    )


#: FROZEN: the MCP row for an input that moved or has no generation, whole.
_BASIS_STALE_ROW = (
    "| `effect_basis_stale` | `reread_and_decide` | an input moved since the read, or was passed with "
    "`owner_generation` `null` or left out, or without the `registration` its read returned. Nothing was "
    "recorded and the key is still unused. `swg_read` each path `stale_members` lists, decide again and begin "
    "again with what that read returned, its `registration` included, never with a number from an earlier read. When "
    "a read returns `owner_generation` `null`, as one of a managed file can after a peer's commit, which reading "
    "again does not clear, call `swg_reacquire` on that path, then `swg_read` every "
    "input. If it stays `null` after two more tries, or the file was deleted, do not fire, and report the key and "
    "the path. When a begin of the key is refused this way a fourth time, stop too, and report the key and the "
    "inputs that keep moving. A tracked file outside `SWG_MANAGED` that was edited outside the coordinator stays "
    "`null` until its content is committed through the coordinator or the edit is undone |"
)


def test_the_guide_says_how_an_input_with_no_generation_gets_one(guide: str) -> None:
    """The MCP begin refuses such an input by its missing number. The library's
    and the HTTP route's refuse the read, and only as far as it can be told, so
    each of those recipes still says to build no member from it."""
    (row,) = _rows_starting(guide, "| `effect_basis_stale` | `reread_and_decide` |")

    assert row == _BASIS_STALE_ROW
    assert (
        "When `generation` is `None`, build no member from that read: the bytes may not be the content of the "
        "version it returned. `reacquire()` and read again, or use `read_for_basis`, which refuses such a read. "
        "While the file holds an edit made outside the coordinator, reading again does not help: commit that "
        "content through the volume, for example with `write`, or undo the edit, then read again."
    ) in _normalized(guide)
    assert (
        "build no member from a strict-mode deny, a `degraded` answer, or one that flags `\"hash_differs\": true` "
        "(at the top level of a fresh answer, under `summary` on a stale one). A flagged answer still reports a "
        "version and an `owner_generation`. When your hash is not the hash of the recorded content, a begin that "
        "names them is refused `effect_basis_stale`: from any session when it passes the `registration` that answer "
        "reported, and without one only from the session that read."
    ) in _normalized(guide)
    assert (
        "Because the check compared the bytes, a `proceed` also settles a read whose `generation` is `None`: the "
        "rule to build no member from it is for a begin without this check. Here `path` must be the file's own path "
        "from the volume's root, since `check_basis`, unlike a read or a begin, follows no link and takes no "
        "absolute path; the member `read_for_basis` returns already names the file so."
    ) in _normalized(guide)


def test_the_guide_lists_what_a_begin_does_not_see_of_a_read(guide: str) -> None:
    """``tests/test_effect_unconfirmed_reads.py`` shows each of them admitted."""
    section = guide.split("**A begin refuses a read of other bytes.**", 1)[1].split("```python", 1)[0]
    listed = [_normalized(item) for item in re.split(r"\n- ", section.split("\n\nTo have the bytes", 1)[0])[1:]]
    assert listed == [
        "a member with no registration that another volume or process passes;",
        "a member that carries the registration of another read: pass the one the same read reported;",
        "a file the coordinator holds no content for, whose reads it cannot compare "
        "(see [What the basis check does not do](#what-the-basis-check-does-not-do));",
        "bytes that came from anywhere but this volume's reads.",
    ]


#: FROZEN: the MCP rows for a reworded payload, a key of another session and
#: a refused gate, each whole. They say what the refusal's own step says.
_MISMATCH_ROW = (
    "| `effect_payload_mismatch` | `check_key` | the key is settled, with the `state` the deny carries, and "
    "was begun with another payload, for another effect or for this one in other words. Other words alone do "
    "not make it another effect. If the `state` is `rejected`, and you have the exact payload the key was "
    "begun with, for this same effect and this same date or release, begin the key again with that payload, "
    "once, and follow that answer unless it is this deny again. That resend only finds the key's record: a "
    "retry key takes the payload the agent decides on now, from inputs it has just read. Otherwise a repeat "
    "of that step must not fire under any key: with `confirmed` it is done, and with `rejected` stop and "
    "report the key. Report it too when you cannot tell whether it is a repeat: two effects given one key by "
    "mistake answer the same, and a retry key begun for one of them is then lost to the other. Only once your "
    "user or host says that the rejected record is of this same effect, and that it did not happen and cannot "
    "still happen, begin it under its next retry key: the effect's first key plus `/2` for the first retry, "
    "then `/3`. Report a retry key that would be over 255 bytes, never shorten it. Only an effect that is not "
    "a repeat takes a new key |"
)
_NOT_OWNER_ROW = (
    "| `effect_not_owner` | `stop_and_report` | another session began the key; a restarted server is another "
    "session than the one that began its keys. With `state` `confirmed` or `rejected` the key is settled "
    "already: if that is not the outcome you sent, do not fire its effect, and report the key and both "
    "outcomes. With `unknown`, do not settle it from here or fire its effect under any key until you are told "
    "that it is settled, and then only as a new begin of the key answers: report the key, whether you fired "
    "it and what you know of its outcome. When the server that began it has stopped, only a named reconciler "
    "settles it, so say that too |"
)
_GATE_STALE_ROW = (
    "| `stale_view`, `reacquire` | `swg_gate` | for every `hold_cause` but the next row's: do not take the "
    "external action, and do not start with `swg_reacquire`. `swg_read` every file the decision used, not only this "
    "one. Only if a read returns `owner_generation` `null`, `swg_reacquire` once, then read every file again: a "
    "`swg_reacquire` or "
    "`swg_write_cas` ends the other files' reads, for every caller of the server, so read every file again "
    "after either one; files recovered one at a time and gated afterwards never all pass, and two callers "
    "that each reacquire first can refuse each other for ever. Decide again, and gate each file with what its "
    "last read returned. After a fourth round refused with this step, or when no file is at the path any more, stop "
    "and report. An effect key begun for the action with `durable` `true` and not fired is settled `rejected` "
    "when the agent stops, decides not to act or would now send another payload, unless another caller of the "
    "server may hold it. Nothing is then fired under that key: to act after all, the agent begins its next "
    "retry key once that settle answers `rejected`. This holds for every refusal of `swg_gate` |"
)


_GATE_UNRECORDED_ROW = (
    "| `stale_view`, `reacquire`, with `hold_cause` `content_claim_absent` | `swg_gate` | do not take the external "
    "action: the coordinator records no content for the file, your `swg_read` could not record it, and reading it "
    "again or a `swg_reacquire` alone does not change that. When `swg_gate` refused other files too, follow this row "
    "before theirs: it ends by reading every file again. Call `swg_status` first. If it shows the file, in any "
    "spelling that opens it or under the path a link leads to, `held_by` `another_agent`, an edit of it is open and its commit "
    "records the content: do not write the file, which would take it from that edit; wait about a minute, "
    "`swg_reacquire`, read and gate again, and report it if the hold is "
    "still there after 30 minutes. When `held` is `null`, `swg_status` cannot tell who holds the file: treat it as "
    "held. If no other agent holds it: `swg_reacquire`, check that what it returns is what "
    "the file should hold, `swg_write` exactly that once and `swg_release` the path, then `swg_read` every file "
    "decided from, decide again and gate each file again, and act only when every one answers `proceed`. If the read "
    "of this file is still refused after about a minute, start again from the `swg_status`. If the read of another "
    "file is, look that file up in `swg_status` the same way: while another agent holds it, or `held` is `null`, do "
    "not write it, but wait about a minute and read it again, and report it after 30 minutes. Once no other agent "
    "holds it, "
    "`swg_reacquire` that file, `swg_write` what it returns, or your change merged into it, and `swg_read` "
    "every file again. When no file is at a path any more, do not take the action, and report it. If the content is "
    "wrong, if you cannot tell, if you may not write the file, or if you cannot send its whole content back "
    "unchanged, stop and report it. An effect key begun for the action and not fired is settled as in the row above |"
)


_READ_STALE_ROW = (
    "| `stale_view`, `reacquire` | `swg_read` | no content was returned. Do not write the path yet, and do not "
    "`swg_reacquire` yet, which drops every hold. Wait about a second and `swg_read` again, for up to about a minute. "
    "If it is still refused then, call `swg_status`. While it shows the file, in any spelling that opens it or under the "
    "path a link leads to, `held_by` `another_agent`, or `held` is `null`, which means it cannot tell, an edit of the file may "
    "be open: do not write the file, which would take it from that edit. Wait about a minute and `swg_read` again, "
    "and after 30 minutes of that, stop and report it. The "
    "holder may be the agent's own Claude Code session, if it edited the file with its own file tools this turn: "
    "that one lets go when the turn ends, so report it instead of waiting. Once no other agent holds the file, or "
    "the user or host says that edit is over, `swg_reacquire`, `swg_write` what it returns, or your change merged "
    "into it, "
    "and `swg_read` again |"
)
_WEDGED_ROW = (
    "| `view_wedged`, `wait_or_escalate` | `swg_write_cas` | nothing was written: the bytes on disk are not the "
    "content recorded for the path. Wait and `swg_read` as above; once it returns content, merge into that and "
    "`swg_write_cas` at its version. If the read is still refused after about a minute, look at `swg_status` and wait "
    "for another agent's open edit as in the `swg_read` row. Once no other agent holds the file, `swg_reacquire`, "
    "merge into what it returns and `swg_write` that once. If `view_wedged` comes back, start again from the "
    "`swg_read`, and report the path if it keeps coming back |"
)


@pytest.mark.parametrize(
    "row", [_MISMATCH_ROW, _NOT_OWNER_ROW, _GATE_STALE_ROW, _GATE_UNRECORDED_ROW, _READ_STALE_ROW, _WEDGED_ROW],
    ids=["mismatch", "owner", "gate", "gate-unrecorded", "read", "compare-and-swap"],
)
def test_the_guide_gives_each_stop_its_end(guide: str, row: str) -> None:
    """A stop with no end leaves allowed work undone for good, and one that
    leaves out who decides sends two agents under two keys."""
    lead = " |".join(row.split(" |")[:2]) + " |"
    assert _rows_starting(guide, lead) == [row]


def test_every_guide_text_that_orders_a_restart_first_asks_whether_the_coordinator_was_only_slow(guide: str) -> None:
    """A restart of a coordinator that answers strands every open key, so the
    row and the overview must not order it where the refusal does not."""
    (row,) = _rows_starting(guide, "| `coordinator_unavailable` | `stop_and_report`, `false` | no usable answer: the coordinator is gone")
    assert (
        "stop; settle the keys and ask `swg_status` as **A coordinator that stops answering** below says; report "
        "that the server must be restarted or, when that status shows the coordinator was only slow, that no "
        "restart is needed, and then `swg_release` the path last;"
    ) in row
    assert (
        "reports that the server must be restarted, unless `swg_status` then shows that the coordinator was only slow"
    ) in _normalized(guide)


def test_the_guide_says_what_a_restart_does_to_open_effect_keys(guide: str) -> None:
    text = _normalized(guide)
    assert (
        "Before that report, unless the refused call was itself a `swg_effect_settle`, the agent settles once each "
        "effect key it began whose outcome it knows and that no other caller of the server may hold: a coordinator "
        "that was only slow still records it. Then, whatever those settles answer and with no key to settle too, it "
        "calls `swg_status`: when that answers `coordinator` `on` and a `per_path` that is not `null`, the coordinator "
        "was only slow and no restart is needed for it, which the agent reports instead. A `swg_effect_settle` that "
        "was itself refused this way is then sent once more; after a `swg_write` the agent also calls `swg_release` "
        "on the path last, since the write may have taken its write grant. Nothing is fired under a key settled "
        "after a begin that answered `durable` `true`."
    ) in text
    assert (
        "Its effect is not fired under any key until the agent is told that it is settled, that the store is fixed "
        "(for a begin that answered `durable` `false`), or that the coordinator has no record of the key (for a begin "
        "that was never admitted), and then only as a new begin of the key answers."
    ) in text
    assert (
        "That restart also ends the sessions that began their effect keys, so have each server settle its keys "
        "before you stop the one that hosts the coordinator."
    ) in text


#: FROZEN: sentences that send a reader to the recovery that ends, each beside
#: one that does not.
_RECOVERIES_THAT_END = {
    "hold-table": "After a refused `swg_gate`, follow its `next_step` instead of the last column: a `swg_reacquire` ends "
    "the reads of every other file the decision used",
    "read-holder": "If it stays denied past that, call `swg_status`: while it shows the file, in any spelling that "
    "opens it or under the path a link leads to, `held_by` `another_agent`, or `held` is `null`, an edit of the file may be open, so do "
    "not write it, which would take it from that edit; wait about a minute and read again, and report it after 30 "
    "minutes. Otherwise the bytes on disk were never recorded",
    "open-edit": "A refusal that outlasts the minute can be another session's open edit, whose bytes reach disk before "
    "its commit, and a `write()` takes the file from it. Call `reacquire()`, which gives back this volume's own holds, "
    "then run `agent-coherence-status --root ROOT`, with `ROOT` this volume's root (for a `remote_endpoint` volume, run "
    "it where its coordinator runs, with that coordinator's root). It may list the file in another spelling that opens "
    "it, under the path a link leads to, or with the middle of a long path cut out. While it shows a session holding "
    "the file `EXCLUSIVE` or `MODIFIED`, or does not list the file, which means it cannot tell, wait and read again, and report it after 30 minutes. Otherwise the bytes on disk were never recorded",
    "open-edit-gate": "A hold that outlasts that can be another session's open edit, and a `write()` takes the file from "
    "it: reacquire, which gives back this volume's own holds, then run `agent-coherence-status --root ROOT`, with "
    "`ROOT` this volume's root (for a `remote_endpoint` volume, run it where its coordinator runs, with that "
    "coordinator's root). It may list the file in another spelling that opens it, under the path a link leads to, or "
    "with the middle of a long path cut out. While it shows a session holding the file `EXCLUSIVE` or `MODIFIED`, or "
    "does not list the file, which means it cannot tell, wait and re-gate, and report it after 30 minutes. Otherwise it is a "
    "change the coordinator has not recorded",
    "open-edit-unrecorded": "Call `reacquire()`, which gives back this volume's own holds, then run "
    "`agent-coherence-status --root ROOT`, with `ROOT` this volume's root (for a `remote_endpoint` volume, run it where "
    "its coordinator runs, with that coordinator's root). It may list the file in another spelling that opens it, under "
    "the path a link leads to, or with the middle of a long path cut out. While it shows a session holding the file "
    "`EXCLUSIVE` or `MODIFIED`, or does not list the file, which means it cannot tell, wait and gate again, and report "
    "it after 30 minutes: an open edit's commit records the content, and a write would take the file from that edit. "
    "Otherwise, to clear the hold, `reacquire()`",
    "landing-commit-then-an-edit": "If reads are still refused after 60 seconds, another session may have an edit of "
    "the file open, and a `write()` would take the file from it. Follow the refused read's message",
    "landing-commit-over-mcp": "after 60 seconds of refused reads, a look at `swg_status` and a wait while another "
    "agent holds the file or `held` is `null`, and only otherwise `swg_reacquire`, merge and `swg_write` once",
    "landing-commit-row": "If `swg_read` still answers `stale_view` after about a minute, call `swg_status`. While it "
    "shows the file, in any spelling that opens it or under the path a link leads to, `held_by` `another_agent`, or "
    "`held` is `null`, an edit of the file may be open: do not write it, which would take it from that edit, but wait "
    "about a minute and `swg_read` again, and report it after 30 minutes. Otherwise the bytes on disk were never "
    "recorded: `swg_reacquire`",
    "landing-commit": "read again, retrying for up to about a minute, with no `reacquire()`, which drops every hold and "
    "can return the old content.",
    "null-stays": "A `swg_reacquire` does not clear it in four cases: a file at version `0`, which is not managed; a "
    "tracked file outside `SWG_MANAGED` that was edited outside the coordinator, until its content is committed "
    "through the coordinator or the edit is undone; every file on a Python coordinator from before v0.17.0, which "
    "does not say "
    "whether it records the file's content, until that coordinator is restarted on the installed version; and every "
    "file on the Claude Code plugin's Node coordinator, which reports no generations.",
    "cas-ends-reads": "A call that reaches the coordinator drops every hold this session has, as `swg_reacquire` does, "
    "and ends the reads `swg_gate` relies on in the same way",
    "refused-session": "neither this session nor the restarted one can settle them, only a "
    "[named reconciler](#naming-a-reconciler).",
    "reconciler-stop": "The stop cuts off every attached `CoherentVolume` and MCP server for good, so restart those "
    "servers and build those volumes again; the reconciler settles the keys they left `unknown`.",
}


@pytest.mark.parametrize("sentence", _RECOVERIES_THAT_END.values(), ids=_RECOVERIES_THAT_END.keys())
def test_the_guide_gives_the_recovery_that_ends(guide: str, sentence: str) -> None:
    assert _normalized(guide).count(sentence) == 1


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
    "`confirmed` if it is there and was applied, `rejected` only if the target shows it did not "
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
            f"admits the key may have lost an earlier attempt under it, so {_LOOK_AT_THE_TARGET_FIRST} Only after a `rejected` settle, re-decide and "
            "use the effect's first key on a durable store: every admission here is non-durable |",
        ),
        (
            _HELD_RECORDED_ROW,
            "| `recorded` | the key has a record. When `begin_outcome` is an `EffectBeginAdmitted`, this call "
            "began it and the effect did not run. A store that admits a held member, such as one restored "
            "from an older copy, may have lost an earlier attempt under the key, so "
            f"{_LOOK_AT_THE_TARGET_FIRST} Only after a `rejected` settle, reacquire, "
            "re-decide and use the effect's next retry key: its first key plus `/2` for the first retry, then "
            "`/3` in its place (see [The owner must outlive the caller's "
            "process](#the-owner-must-outlive-the-callers-process)); when the admission's `durable` is false, "
            "use the first key on a durable "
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
    target before any settle, and to another key only after a ``rejected``
    one: the next retry key where the record is durable, and the first key on
    a durable store where it is not. Pinned whole, so no settle can be added
    to either row."""
    (row,) = _rows_starting(_with_a_key(guide), prefix)

    assert row == expected


#: Each paragraph and row outside the rule's own heading that sends a reader to
#: look an effect up and then settle its key, by how it starts.
_LOOKUP_PLACES = (
    "| `effect_outcome_unknown` | begin |",
    "| `effect_outcome_unknown` | `reconcile` |",
    _STUCK_KEY_LEAD,
    _MCP_BEGIN_ANSWER_LEAD,
    "The capture is one `read_with_version_generation(path, want_registration=True)`",
    _NOT_DURABLE_ROW,
    _HELD_RECORDED_ROW,
    "The function, and the object while `gate()` ended it, may have done work",
)


@pytest.mark.parametrize("lead", _LOOKUP_PLACES)
def test_each_place_that_sends_a_reader_to_look_an_effect_up_points_at_the_rule(guide: str, lead: str) -> None:
    """What a lookup has to show is stated once. A place that says only
    "look it up" lets a reader settle ``rejected`` on an empty search."""
    units = [_normalized(unit) for unit in re.split(r"\n\s*\n|\n(?=\|)", guide)]
    (place,) = [unit for unit in units if unit.startswith(lead)]
    assert "cannot still happen" in place, lead
    assert _REJECTED_LINK in place, lead


_LAZY_EFFECT_LEAD = "`effect` must do its work when called."
_AFTER_THE_LAZY_EFFECT = "The key's owner is the volume's session,"


def test_the_keyed_gate_says_what_it_ends_of_a_lazy_effect_and_what_may_still_run(guide: str) -> None:
    """Pinned whole: what ``gate()`` ends of a lazy object, what it cannot
    end, and how to settle after either, so neither an absolute ("never
    runs") nor a settle that skips the wait passes."""
    subsection = _with_a_key(guide)
    lazy_effect = subsection[subsection.index(_LAZY_EFFECT_LEAD) : subsection.index(_AFTER_THE_LAZY_EFFECT)]

    assert _normalized(lazy_effect) == (
        "`effect` must do its work when called. A coroutine, generator or async "
        "generator function is refused with `TypeError` before anything is read, so "
        "no key is begun. A plain function that returns a coroutine, a generator, "
        "an async generator or another awaitable was called after the begin: "
        "`gate()` ends what it returned where it can and raises `TypeError`. A "
        "coroutine, generator or async generator nothing has started runs none of "
        "its body, not even later from a reference the function kept. One that was "
        "started gets `GeneratorExit` at each point its cleanup stops, up to eight "
        "times in all, so its cleanup ends inside `gate()` but need not complete. "
        "It runs under any lock you hold around the call, so a cleanup that takes "
        "the same lock can wait for ever. A cleanup that catches `GeneratorExit` "
        "and retries in a loop repeats its work there. `gate()` stops once a pass "
        "leaves the cleanup holding the same objects, even when it changed what is "
        "in one, such as a connection pool it empties. A loop gets all eight when a "
        "variable, its own or one of what it awaits, gets a new object on each "
        "pass, such as a count of its attempts, a text it builds again or the "
        "future inside `asyncio.sleep(1)`; when it waits inside a `with` block it "
        "enters on each pass, such as `contextlib.suppress`; or when it holds a "
        "list, a dict, a tuple or another object Python makes no weak reference to, "
        "since `gate()` would have to keep that object alive to know it again. A "
        "new error usually does not count: `gate()` knows one only by its address, "
        "and Python gives the next one the same address unless something keeps the "
        "one before it, such as the new error, a list or a log handler, or takes "
        "its memory first. The `TypeError` says that `gate()` closed the object, or "
        "that some of it may still be running. Its `__cause__` is the error that "
        "stopped the close, if one did: any `Exception`, `asyncio.CancelledError` "
        "or `trio.Cancelled` its cleanup raised, or an error that says the object "
        "ignored the exit or was already running. Anything else, such as "
        "`KeyboardInterrupt`, reaches you as itself. It says the second when: - "
        "another thread or task is running the object or what it was awaiting, or "
        "it has a step in flight; - its cleanup keeps catching `GeneratorExit`: it "
        "stopped where it had stopped before, holding the same objects, or it "
        "caught the eighth; - it has only `__await__`, so there is nothing `gate()` "
        "can close; - a coroutine, generator or async generator it was awaiting is "
        "still suspended once the close is over. Python closes an awaited coroutine "
        "only once, so one whose own cleanup had to wait, such as an `async with` "
        "whose exit awaits, stays suspended for as long as the effect, or anything "
        "else, refers to it. Before Python 3.13 so does any async generator it was "
        "reading; - it was waiting on an async generator, itself or through what it "
        "was awaiting, and nothing refers to that generator any more. It waits on "
        "one in an `async for`, in an `aclose()`, and in an `async with` over a "
        "`contextlib.asynccontextmanager` whose entry or exit waits. A running "
        "event loop takes over one that had not ended, to end it later, and "
        "`gate()` cannot see whether this one had. So an `async for row in rows()` "
        "reads this way even when `rows()` ended; - it was stopped in an "
        "`asend(value)` or an `anext(it, default)` that holds two coroutines or "
        "generators, the one it runs and a value or a default that is one itself, "
        "so `gate()` cannot tell which it was running; - an error its cleanup "
        "raised keeps a frame that `gate()` cannot place. On Python 3.11 that is "
        "the frame of a coroutine the cleanup itself awaited, such as an `async "
        "with` exit, when the error passed through it, even when all of it ended. "
        "When nothing else runs such an object, the code that handles its next "
        "`GeneratorExit` runs when its last reference goes. That is inside `gate()` "
        "if the function kept none, with three exceptions: an event loop can take "
        "over an async generator and end it later; a reference cycle can keep what "
        "an object was awaiting until a garbage collection; and on Python 3.11 an "
        "error that passed through a coroutine the cleanup itself awaited keeps "
        "what that coroutine, and each function it called on the way to the error, "
        "held, such as a file lock, until you drop the error. If the function kept "
        "one, the error can hold it too, through `effect`. So before you settle, "
        "make sure it cannot run: join the thread or await the task that runs it, "
        "leave the handler that caught the error, and drop every reference to the "
        "object, to what it awaited and to the error. Then call `gc.collect()` "
        "several times: an object dropped in the middle of its cleanup can leave "
        "what it awaited in a reference cycle, and collecting one can uncover the "
        "next, even after a call that returned 0. A collection can also hand an "
        "async generator to a running event loop, so let the loop run after each "
        "call, or do this once `asyncio.run()` has returned. Only the end of the "
        "process that called `effect` rules out all of it. Work the object or its "
        "cleanup handed to a task, a thread or an executor runs on either way. So "
        "can what `gate()` does not see, whichever text you get: - a generator or "
        "async generator held between two of its items, by a `for`, an `async for`, "
        "an `async with` over a `contextlib.asynccontextmanager`, or a variable "
        "after `next()` or `anext()`. An event loop can close an async one later, "
        "even one only a local variable held, and its cleanup then runs in full; - "
        "a coroutine or a generator that the object or its cleanup started without "
        "awaiting it, and put anywhere but a local variable of its own calls, such "
        "as an error's arguments, the object an `AttributeError` names, a list, a "
        "reference cycle, a variable an inner function uses too, a call whose error "
        "the cleanup caught and kept, or a call another thread made; - one awaited "
        "by a coroutine or generator that the cleanup closed itself, as in "
        "`work.close()`; - one that a helper's cleanup was awaiting when Python "
        "dropped the helper. That is a coroutine or generator the object was "
        "awaiting, or one that was started and only held in a local variable, "
        "whose own cleanup had to wait and which nothing else refers to. "
        "What it was awaiting stays suspended if your code keeps it, and can "
        "otherwise end at a later garbage collection; - one reached through an "
        "object that is neither a coroutine nor a generator, such as `map` or a "
        "wrapper class with its own iterator. A future or a task, anything "
        "`asyncio.isfuture` accepts, is not refused, since its work is already on "
        "its way; any other awaitable handle, such as another framework's future, "
        "is refused as one that may still be running. A lazy object that is not "
        "awaitable, such as an iterator that is not a generator, is not seen, and a "
        "task that was driving a coroutine the function returned fails or stays "
        "pending once `gate()` ends it. An error the cleanup raised keeps the "
        "frames it passed through. `gate()` clears those it can tell ran under its "
        "close, so what only their locals held ends there, what a call held before "
        "what its caller held, and leaves the others alone, such as those of an "
        "error other code raised and still holds. When the cleanup raised nothing, "
        "it clears none. A dict that `locals()` returned and your code kept stays "
        "as it was. One limit: Python does not record when a frame ran. If the "
        "object, or a worker its cleanup ran, raised an error before the close and "
        "the cleanup raises it again or raises from it, that error's frames are "
        "cleared too, and an object only they held is finalized inside `gate()`. "
        "The function, and the object while `gate()` ended it, may have done work, "
        "so the record stays `unknown`: settle it by what the effect's target "
        "shows, as any other `unknown` record, `rejected` only if the target shows "
        "it did not happen and cannot still happen (see [Settling a key "
        "`rejected`](#settling-a-key-rejected))."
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


def _doc(verb: Callable[..., object]) -> str:
    return _normalized(inspect.getdoc(verb) or "")


def test_the_begin_doc_keeps_one_caller_to_one_worker_at_a_time() -> None:
    """The settle compares the caller's identity and nothing else, so two
    threads that pass one ``caller`` are one owner."""
    assert (
        "Use one ``caller`` in one worker at a time (a process, thread or task): two workers running at once "
        "under it, in one process or in two, settle each other's keys, and the record cannot tell them apart."
    ) in _doc(CoordinatorService.effect_begin)


@pytest.mark.parametrize("settle", [CoordinatorService.effect_settle, CoherentVolume.effect_settle], ids=["service", "volume"])
def test_each_settle_doc_says_what_a_lookup_shows_and_ends_the_right_to_run(settle: Callable[..., object]) -> None:
    """A caller who reads only the docstring settles ``rejected`` on what it
    lists, and may run the effect after a settle whose answer was lost."""
    doc = _doc(settle)
    for words in (
        "no call already sent",
        "shows every write the target has applied, which a search or a list that can lag behind does not.",
        "A call the target has only accepted or queued settles the key neither way: it can still happen, and it "
        "can still fail. When you cannot tell, leave the key ``unknown`` and report it.",
        "Once you have asked to settle a key, never run its effect under that key, whatever this call returns or "
        "raises and whatever a later read of the record shows. Only once the effect's latest key is settled "
        "``rejected`` may you begin its next retry key: the first key plus ``/2`` for the first retry, then ``/3`` in "
        "its place. One case differs: when the begin of that rejected key answered ``durable`` ``False``, begin the "
        "effect's first key instead, on a store that keeps its records.",
    ):
        assert words in doc, words


def _constant_doc(name: str) -> str:
    """The string under ``name``'s assignment in ``ccs.core.exceptions``, on
    one line: ``getdoc`` cannot read it."""
    body = ast.parse(inspect.getsource(exceptions_module)).body
    (doc,) = [
        after.value.value for constant, after in zip(body, body[1:])
        if isinstance(constant, ast.Assign) and [getattr(target, "id", None) for target in constant.targets] == [name]
        and isinstance(after, ast.Expr) and isinstance(after.value, ast.Constant)
    ]
    return _normalized(doc)


def test_the_source_spells_the_retry_key_where_it_says_a_rejected_key_is_spent() -> None:
    """The reason's own doc and the comment on the ``rejected`` state are what
    a caller's editor shows. Other payload bytes alone do not make another
    effect, so the mismatch's doc sends nobody to a key of its own."""
    retry_key = (
        "The key stays spent. To retry, the caller begins the effect's next retry key, and only once its latest key "
        "is settled ``rejected``: the first key plus ``/2`` for the first retry, then ``/3`` in its place."
    )
    states = _normalized(inspect.getsource(types_module).replace("\n#", " "))

    from_the_first_key = (
        "When the begin of that latest key answered ``durable`` ``False``, the caller starts again from the first key "
        "instead, on a store that keeps its records."
    )

    assert states.count(retry_key) == 1 and states.count(from_the_first_key) == 1
    assert (
        f"{from_the_first_key} From there, each begin refused for this reason moves it on to the next retry key."
    ) in _constant_doc("EFFECT_KEY_REJECTED_REASON"), "a store that holds the first key as rejected would loop"
    assert retry_key.replace("The key", "the key", 1) in _constant_doc("EFFECT_KEY_REJECTED_REASON")
    assert "Never shorten a key to make a retry key fit." in _constant_doc("EFFECT_KEY_REJECTED_REASON")
    assert (
        "the key names another effect, or the same one with other payload bytes, which alone do not make it "
        "another effect."
    ) in _constant_doc("EFFECT_PAYLOAD_MISMATCH_REASON")
    assert (
        "a search or a list that can lag behind may miss it. A call the provider has only accepted or queued can "
        "still happen or fail. When you cannot tell, leave the key ``unknown`` and report it."
    ) in _constant_doc("EFFECT_OUTCOME_UNKNOWN_REASON")


_CHANGELOG_PATH = _GUIDE_PATH.parents[1] / "CHANGELOG.md"


def _changelog_entry(lead: str) -> str:
    """The one CHANGELOG bullet that starts with ``lead``, on one line. It is
    looked up in the whole file, since a release moves it to a new section."""
    entries = re.split(r"\n(?=- \*\*|#{2,3} )", _CHANGELOG_PATH.read_text(encoding="utf-8"))
    (found,) = [each for each in entries if each.startswith(f"- **{lead}")]
    return _normalized(found)


# Word for word: what a reader does with a key after an error is decided by
# these sentences, and a softer word in one ("settle", "fire") is unsafe.
_CHANGELOG_ENTRIES = {
    "`gate()` takes `idempotency_key=` and `payload_digest=`": (
        "- **`gate()` takes `idempotency_key=` and `payload_digest=` and returns the key's record, never the "
        "effect's value.** With both, the effect runs only under a record of the key begun before it with the "
        "read it was decided from, and only when that record is durable; the call returns the record in state "
        "`unknown`, for you to settle once you know the effect's outcome. When the effect does not run, "
        "`EffectNotRun` (new in `ccs.core.exceptions`) or the hold's `StaleView` says what the key holds in "
        "`key_state`, one of `KEY_STATES`, with the begin's answer in `begin_outcome`. A hold sends a begin only "
        "after a forward move of the version or the ownership generation, which stores nothing. With a key, "
        "`effect` must do its work when called: a coroutine, generator or async generator function is refused "
        "before anything is read; when a plain function returns one of those objects or another awaitable that is "
        "not a future or a task, `gate()` raises `TypeError`, leaving the key's record `unknown`. It ends a "
        "coroutine, generator or async generator first, so one nothing started never runs, and the cleanup of a "
        "started one gets `GeneratorExit` up to eight times. The `TypeError` says whether `gate()` closed the "
        "object or some of it may still be running, as with an awaitable that has only `__await__`, an object "
        "another thread is running, or a coroutine it was awaiting that the function also kept and whose "
        "cleanup had to wait. If it may, make sure "
        "it cannot run before you settle the key. The guide lists what `gate()` does not see. When the call "
        "begins a record and "
        "does not run the effect under it, as when the record is not durable, look for the effect at its target, "
        "whatever key it went under, before settling the key: the store that admitted the key may have lost an "
        "earlier attempt that fired. Without the keywords, `gate()` still returns what `effect` returned and "
        "keeps no record. The guide's [`gate()`](docs/guide.md#with-a-key) section describes the states and what "
        "to do in each, and what a key does not prove."
    ),
    "`swg_effect_begin` no longer tells an agent to fire": (
        "- **`swg_effect_begin` no longer tells an agent to fire on a record that would not survive a restart.** "
        "Its answer for a `durable: false` admission said to fire the effect once now. It now says not to fire, "
        "to look for the effect at its target first, to settle the key or report it, and after a `rejected` "
        "settle to tell the user or host the effect was not fired. A coordinator on the in-memory registry or a "
        "SQLite store kept in memory answers `durable: false` to every begin. Two refusal next steps no longer "
        "lead there either. `effect_input_invalid` now says to fire the effect only when a begin answers state "
        "unknown and `durable=true` and it has not fired yet. After a lost begin (`commit_unconfirmed`), the "
        "agent fires on an admitted begin only when it answers `durable=true`; on `durable=false` it looks for "
        "the effect at its target first."
    ),
}


@pytest.mark.parametrize("lead", list(_CHANGELOG_ENTRIES), ids=["keyed-gate", "swg-effect-begin"])
def test_the_changelog_says_what_to_do_with_a_key_word_for_word(lead: str) -> None:
    assert _changelog_entry(lead) == _CHANGELOG_ENTRIES[lead]
