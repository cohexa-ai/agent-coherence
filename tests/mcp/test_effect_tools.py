"""The MCP effect tools against a real loopback coordinator.

An MCP agent records an irreversible external effect with ``swg_effect_begin``
before it fires it, naming the text it will send and each input its decision
read, and records the outcome with ``swg_effect_settle``. The server hashes
both texts as UTF-8 and passes on only the digests. Every refusal is a typed
deny whose reason is an effect reason, never ``internal_error``, and none tells
the agent to fire.

Tests drive the sync ``_do_*`` helpers with real ``CoherentVolume`` instances,
as the other tool modules do. A test scripts a coordinator answer only to reach
one it gives under a fault (an HTTP 500), and says so.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import io
import json
import logging
import urllib.error
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.adapters.claude_code.coordinator_server import caller_principal_identity
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli import coherence_effect
from ccs.core.exceptions import EFFECT_REASONS
from ccs.mcp.server import (
    EffectBasisInput,
    EffectBeginCall,
    EffectSettleCall,
    _do_effect_begin,
    _do_effect_settle,
    _do_gate,
    _do_reacquire,
    _do_read,
    _do_write,
    _do_write_cas,
    build_server,
)
from ccs.mcp.session import SessionConfig
from tests.mcp._stdio_harness import ToolAnswer, stdio_servers

PLAN = "data/plan.md"
KEY = "post-weekly-summary"
#: FROZEN: the SHA-256 of the UTF-8 bytes of "abc" (FIPS 180-2, appendix B.1).
_ABC_SHA256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
#: FROZEN: "café" as UTF-8 bytes, written out so the test never encodes with
#: the code's own call.
_CAFE_UTF8 = b"caf\xc3\xa9"
#: FROZEN duplicates of the recover verbs the tools answer, never read off the
#: code under test.
_RECONCILE = "reconcile"
_BEGIN_AGAIN = "begin_again"
_STOP = "stop_and_report"
_REREAD = "reread_and_decide"
_CHECK_KEY = "check_key"
_FIX_INPUT = "fix_input"
#: The reconciler session the coordinator is started naming, and its identity
#: as the coordinator derives it.
_RECONCILER_SESSION = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
_RECONCILER = str(caller_principal_identity(_RECONCILER_SESSION))


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=1.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


@pytest.fixture
def workspace(tmp_path: Path) -> Iterator[Path]:
    """A workspace holding :data:`PLAN`, whose coordinator is stopped after the test."""
    target = tmp_path / PLAN
    target.parent.mkdir(parents=True)
    target.write_bytes(b"plan v1")
    yield tmp_path
    stop_coordinator(tmp_path)


def _vol(root: Path, cfg: LifecycleConfig) -> CoherentVolume:
    return CoherentVolume(root, managed=("data/**",), on_error="strict", config=cfg)


def _config(root: Path) -> SessionConfig:
    return SessionConfig(root=root.resolve(), managed=("data/**",))


def _basis_from_read(vol: CoherentVolume, root: Path) -> list[EffectBasisInput]:
    """The basis an agent builds from its own ``swg_read`` of :data:`PLAN`."""
    read = _do_read(vol, _config(root), PLAN).structuredContent
    return [EffectBasisInput(
        PLAN, read["version"], owner_generation=read["owner_generation"], registration=read.get("registration")
    )]


def _begin(vol: CoherentVolume, root: Path, payload: str = "abc", key: str = KEY):
    return _do_effect_begin(vol, _config(root), EffectBeginCall(key, payload, _basis_from_read(vol, root)))


def _settle(vol: CoherentVolume, settled_as: str = "confirmed", evidence: str = "receipt 42", key: str = KEY):
    return _do_effect_settle(vol, EffectSettleCall(key, settled_as, evidence))


def _name_reconciler(root: Path) -> None:
    """Name :data:`_RECONCILER` in the workspace before its coordinator starts."""
    coherence = root / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "effect-reconciler.json").write_text(json.dumps({"format": 1, "reconciler": _RECONCILER}))


def _answer(result) -> tuple[str | None, str | None]:
    """The refusal's reason, None when admitted, and the record's state."""
    return result.structuredContent.get("reason"), result.structuredContent.get("state")


def _http_500(monkeypatch: pytest.MonkeyPatch, route: str) -> None:
    """Answer every request to ``route`` with an HTTP 500, as a coordinator
    failing mid-request does; every other request goes to the coordinator."""
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path != route:
            return real_post(endpoint, path, copy.deepcopy(payload), **kwargs)
        raise urllib.error.HTTPError(route, 500, "scripted", {}, io.BytesIO(b"{}"))  # type: ignore[arg-type]

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)


# --- what an agent sees listed ---------------------------------------------


def test_the_two_effect_tools_take_exactly_these_inputs() -> None:
    """``swg_effect_begin`` takes the key, the payload as text and the basis,
    each member exactly the four keys a read returns; ``swg_effect_settle``
    the key, the outcome and the evidence as text. Prevents a digest input an
    agent without a shell cannot compute, and a member key dropped unseen."""
    tools = {tool.name: tool for tool in asyncio.run(build_server().list_tools())}
    begin = tools["swg_effect_begin"].inputSchema
    settle = tools["swg_effect_settle"].inputSchema
    member = begin["$defs"][begin["properties"]["basis"]["items"]["$ref"].rsplit("/", 1)[1]]

    assert set(begin["properties"]) == set(begin["required"]) == {"key", "payload", "basis"}
    assert set(member["properties"]) == {"path", "version", "owner_generation", "registration"}
    assert set(member["required"]) == {"path", "version"}
    assert member["additionalProperties"] is False
    assert set(settle["properties"]) == set(settle["required"]) == {"key", "settled_as", "evidence"}
    assert settle["properties"]["settled_as"]["enum"] == ["confirmed", "rejected"]


# --- the texts are hashed as UTF-8 and go nowhere else ----------------------


def test_begin_records_the_utf8_digest_of_the_payload_and_answers_key_state_durable(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """An admitted begin answers exactly ``key``, ``state`` and ``durable``,
    never a success value, and the record holds the SHA-256 of the payload
    text's UTF-8 bytes. Prevents a digest an agent's other tools cannot
    reproduce (another encoding) and an answer an agent reads as "done"."""
    vol = _vol(workspace, fast_cfg)

    ascii_begun = _begin(vol, workspace, "abc")
    accented_begun = _begin(vol, workspace, "café", key="post-cafe-note")

    assert ascii_begun.isError is False
    body = ascii_begun.structuredContent
    assert set(body) == {"key", "state", "durable"}
    assert body["key"] == KEY and body["state"] == "unknown" and isinstance(body["durable"], bool)
    assert vol.get_effect_record(KEY).payload_digest == _ABC_SHA256
    assert accented_begun.isError is False
    assert vol.get_effect_record("post-cafe-note").payload_digest == hashlib.sha256(_CAFE_UTF8).hexdigest()


#: FROZEN: what an admitted begin tells the agent to do, by ``durable``.
_BEGUN_DURABLE = (
    "recorded the key as unknown: fire the effect once now, unless you already fired it under this key "
    "or already sent a settle for this key (a rejected one sent after durable=false no longer counts "
    "once your user or host says that the store is fixed), then record its outcome with "
    "swg_effect_settle. Three more cases forbid firing: in any of them, report the keys to your user or "
    "host instead. This is a retry key (/2, /3 and so on), and you do not know that the key before it "
    "was settled rejected (you know it when you settled it, its begin answered effect_key_rejected, or "
    "they told you). You fired this effect before, for this same date or release if it recurs, under "
    "another key or with no key, and you have neither found nor been told by them that it did not happen "
    "and cannot still happen. An earlier begin of it answered durable=false, and you still cannot tell "
    "whether it happened"
)
_BEGUN_NOT_DURABLE = (
    "recorded the key as unknown, but this record would not survive a coordinator restart "
    "(durable=false): do not fire the effect. A store that admits the key may have lost an earlier "
    "attempt under it, so look for the effect at its target first, whatever key it went under: settle it "
    "confirmed with swg_effect_settle if it is there and was applied, rejected only if the target shows "
    "it did not happen and cannot still happen (a search or a list that can lag behind does not show "
    "that), and when you cannot tell, leave the key unknown, report it to your "
    "user or host, and do not begin the effect again, on a fixed store either, until they say that it "
    "did not happen and cannot still happen. After a rejected settle, stop: tell your user or host that "
    "the effect was not fired and that this coordinator's store does not keep effect records across a "
    "restart. Begin it again only when they say that the store is fixed, and then from the effect's "
    "first key, even one you settled: the fixed store may have lost these records, and only "
    "effect_key_rejected, or a refusal's own step, moves you on to the next retry key"
)


def _answer_admitted_begins_as(monkeypatch: pytest.MonkeyPatch, durable: bool) -> None:
    """Pass every request to the coordinator, and answer each admitted begin
    with ``durable`` as given, as a coordinator on a store kept in memory
    answers ``false``."""
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        answer = real_post(endpoint, path, copy.deepcopy(payload), **kwargs)
        if path == "/hooks/effect-begin" and isinstance(answer, dict) and answer.get("ok") is True:
            return {**answer, "durable": durable}
        return answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)


@pytest.mark.parametrize("durable", [True, False], ids=["durable", "not-durable"])
def test_an_admitted_begin_says_to_fire_only_when_its_record_is_durable(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, durable: bool
) -> None:
    """A record that would not survive a restart may have lost an attempt
    that fired, so the agent does not fire under it: it looks at the
    target, then settles or reports the key."""
    _answer_admitted_begins_as(monkeypatch, durable)
    vol = _vol(workspace, fast_cfg)

    begun = _begin(vol, workspace)

    assert begun.structuredContent == {"key": KEY, "state": "unknown", "durable": durable}
    assert [block.text for block in begun.content] == [_BEGUN_DURABLE if durable else _BEGUN_NOT_DURABLE]


def test_settle_records_the_utf8_digest_of_the_evidence_and_answers_key_and_state(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The owner's settle answers ``key`` and the settled state, and the
    record holds the SHA-256 of the evidence text's UTF-8 bytes."""
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False

    settled = _settle(vol, "confirmed", "café")

    assert settled.isError is False
    assert settled.structuredContent == {"key": KEY, "state": "confirmed"}
    assert vol.get_effect_record(KEY).evidence_digest == hashlib.sha256(_CAFE_UTF8).hexdigest()


def test_neither_the_payload_nor_the_evidence_text_reaches_a_log_record(
    workspace: Path, fast_cfg: LifecycleConfig, caplog: pytest.LogCaptureFixture
) -> None:
    """A begin, a refused second begin and a settle, every logger at DEBUG:
    no record's message or arguments hold either text. Prevents the payload or
    the evidence, which may be a message body or a receipt, landing in a log."""
    payload, evidence = "PAYLOAD-MARKER-7f3a", "EVIDENCE-MARKER-91c2"
    caplog.set_level(logging.DEBUG)
    vol = _vol(workspace, fast_cfg)

    _begin(vol, workspace, payload)
    _begin(vol, workspace, payload)
    _settle(vol, "confirmed", evidence)

    logged = [f"{record.getMessage()} {record.args!r}" for record in caplog.records]
    assert logged, "the run logged nothing, so this test would see nothing"
    assert [line for line in logged if payload in line or evidence in line] == []


# --- refusals are typed, and none says to fire ------------------------------


def test_a_second_begin_of_an_unsettled_key_answers_the_reconcile_deny(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The key is recorded and unsettled: a second begin is refused
    ``effect_outcome_unknown`` with ``recover=reconcile``, the record's state,
    and words that say not to fire, not to begin again and not to change the
    key. Prevents a second firing of an effect the first begin may have fired."""
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False

    again = _begin(vol, workspace)

    body = again.structuredContent
    assert again.isError is True
    assert (body["reason"], body["recover"], body["retryable"]) == ("effect_outcome_unknown", _RECONCILE, False)
    assert (body["key"], body["state"]) == (KEY, "unknown")
    for words in ("Do not fire the effect", "do not begin this key again", "do not change the key"):
        assert words in body["next_step"], words


def test_a_payload_mismatch_carries_the_state_and_says_no_key_may_repeat_that_step(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """A key settled ``confirmed`` begun again with another payload is refused
    ``effect_payload_mismatch``; the answer carries the state in its fields and
    its text, and says a repeat of that step must not fire under any key
    before it says a different effect takes a new key. Prevents an agent that
    changed a payload from re-firing the same step under a fresh key."""
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace, "abc").isError is False
    assert _settle(vol).isError is False

    mismatch = _begin(vol, workspace, "abd")

    body = mismatch.structuredContent
    assert (body["reason"], body["recover"], body["state"]) == ("effect_payload_mismatch", _CHECK_KEY, "confirmed")
    assert "The key's record is confirmed." in body["detail"]
    step = body["next_step"]
    assert step.index("must not fire under any key") < step.index("takes a new key")


def test_the_exact_payload_leads_from_a_reworded_one_to_the_retry_key(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """On a key settled ``rejected``, other words answer
    ``effect_payload_mismatch``. The exact payload, sent once, answers
    ``effect_key_rejected``, whose step gives the retry key. The first refusal
    says which payload that key takes: the resent one may be out of date."""
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace, "charge 100").isError is False
    assert _settle(vol, "rejected", "the provider has no such charge").isError is False

    reworded = _begin(vol, workspace, "charge one hundred")
    exact = _begin(vol, workspace, "charge 100")
    retried = _begin(vol, workspace, "charge one hundred", key=f"{KEY}/2")

    assert _answer(reworded) == ("effect_payload_mismatch", "rejected")
    assert "If the state is rejected, and you have the exact payload" in reworded.structuredContent["next_step"]
    assert (
        "That resend only finds the key's record: under a retry key pass the payload you decide on now, from inputs "
        "you have just read."
    ) in reworded.structuredContent["next_step"]
    assert _answer(exact) == ("effect_key_rejected", "rejected")
    assert "its next retry key" in exact.structuredContent["next_step"]
    assert _answer(retried) == (None, "unknown")


def test_after_a_rejected_settle_two_agents_that_derive_the_retry_key_get_one_admission(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """A key settled ``rejected`` stays spent. Two sessions that both spell the
    retry as the first key plus ``/2`` meet on one key: the first begin is
    admitted, the second refused. Two spellings would admit both."""
    vol, other = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False
    assert _settle(vol, "rejected", "the provider has no such message").isError is False

    spent = [_answer(_begin(session, workspace)) for session in (vol, other)]
    retries = [_answer(_begin(session, workspace, key=f"{KEY}/2")) for session in (vol, other)]

    assert spent == [("effect_key_rejected", "rejected")] * 2
    assert retries == [(None, "unknown"), ("effect_outcome_unknown", "unknown")]


@pytest.mark.parametrize(
    "key_after_the_fix, second_agent",
    [
        (KEY, ("effect_outcome_unknown", "unknown")),
        (f"{KEY}/2", (None, "unknown")),
    ],
    ids=["the-first-key", "a-retry-key"],
)
def test_on_a_store_that_lost_its_records_only_the_first_key_gives_two_agents_one_admission(
    workspace: Path, fast_cfg: LifecycleConfig, key_after_the_fix: str, second_agent: tuple[str | None, str]
) -> None:
    """The store here has no record, like one replaced after a begin answered
    ``durable: false``. An agent that settled the first key ``rejected`` on the
    old store begins again, and a second agent begins the same effect under its
    first key. Only the first key tells the second one to stop; a retry key
    leaves both admitted, so the step would fire twice."""
    first, second = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)

    assert _answer(_begin(first, workspace, key=key_after_the_fix)) == (None, "unknown")

    assert _answer(_begin(second, workspace)) == second_agent


def test_a_retry_key_over_the_bound_is_refused_and_two_shortened_forms_of_it_are_both_admitted(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """A first key of 254 bytes fits and its ``/2`` does not. Two sessions
    that each shorten that retry key their own way are both admitted, so the
    effect would fire twice. The texts say to report the key instead, and
    name the refusal by the ``input`` this answer carries."""
    vol, other = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    first_key = "k" * 254
    assert _begin(vol, workspace, key=first_key).isError is False
    assert _settle(vol, "rejected", "the provider has no such message", key=first_key).isError is False

    refused = _begin(vol, workspace, key=f"{first_key}/2").structuredContent
    one = _answer(_begin(vol, workspace, key=f"{first_key[:-1]}/2"))
    another = _answer(_begin(other, workspace, key=f"{first_key[:-2]}/2"))

    assert (refused["reason"], refused["input"]) == ("effect_input_invalid", "key")
    assert (one, another) == ((None, "unknown"), (None, "unknown"))


def test_a_key_in_use_answers_from_its_record_and_a_shortened_one_is_admitted_as_new(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """An agent handed a key begins that key. One that cut it to leave room
    for a retry number would fire an effect already recorded as done."""
    vol, other = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    handed_over = "k" * 253
    assert _begin(vol, workspace, key=handed_over).isError is False
    assert _settle(vol, key=handed_over).isError is False

    unchanged = _answer(_begin(other, workspace, key=handed_over))
    shortened = _answer(_begin(other, workspace, key=handed_over[:250]))

    assert unchanged == ("effect_already_confirmed", "confirmed")
    assert shortened == (None, "unknown")


def test_a_stale_basis_is_refused_with_each_stale_member_as_the_agent_passed_it(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The agent reads the plan, a write moves it, and the begin names the
    old read: ``effect_basis_stale`` with ``recover=reread_and_decide``, the
    member as passed, no state, and no record kept."""
    vol = _vol(workspace, fast_cfg)
    config = _config(workspace)
    basis = _basis_from_read(vol, workspace)
    assert _do_write(vol, config, PLAN, "plan v2").isError is False

    stale = _do_effect_begin(vol, config, EffectBeginCall(KEY, "abc", basis))

    body = stale.structuredContent
    assert (body["reason"], body["recover"], body["retryable"]) == ("effect_basis_stale", _REREAD, False)
    member = basis[0]
    assert body["stale_members"] == [{
        "path": PLAN, "version": member.version,
        "owner_generation": member.owner_generation, "registration": member.registration,
    }]
    assert "state" not in body
    assert vol.get_effect_record(KEY) is None


#: A link inside the workspace to :data:`PLAN`.
_LINK = "data/link.md"


def _read_as_basis(vol: CoherentVolume, root: Path, path: str) -> list[EffectBasisInput]:
    read = _do_read(vol, _config(root), path).structuredContent
    return [EffectBasisInput(
        path, read["version"], owner_generation=read["owner_generation"], registration=read.get("registration")
    )]


def test_a_basis_read_through_a_link_in_the_workspace_is_admitted_and_recorded_under_the_file(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """``swg_read`` of a link reads the file it names, so a begin naming the
    link must reach that file's row: otherwise it is refused stale on every
    try, and its next step (read again, begin again) never ends."""
    (workspace / _LINK).symlink_to("plan.md")
    vol = _vol(workspace, fast_cfg)

    begun = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", _read_as_basis(vol, workspace, _LINK)))

    assert begun.isError is False, begun.structuredContent
    assert begun.structuredContent["state"] == "unknown"
    assert [member.path for member in vol.get_effect_record(KEY).basis] == [PLAN]


def test_a_stale_member_named_through_a_link_is_listed_as_the_agent_passed_it(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The agent re-reads what ``stale_members`` lists, so it must list the
    name the agent used, not the file the link led to."""
    (workspace / _LINK).symlink_to("plan.md")
    vol = _vol(workspace, fast_cfg)
    config = _config(workspace)
    basis = _read_as_basis(vol, workspace, _LINK)
    assert _do_write(vol, config, PLAN, "plan v2").isError is False

    stale = _do_effect_begin(vol, config, EffectBeginCall(KEY, "abc", basis))

    body = stale.structuredContent
    assert (body["reason"], body["recover"]) == ("effect_basis_stale", _REREAD)
    assert [member["path"] for member in body["stale_members"]] == [_LINK]
    assert vol.get_effect_record(KEY) is None


def test_a_basis_link_that_loops_is_the_invalid_path_answer_not_an_untyped_error(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    (workspace / "data" / "loop.md").symlink_to("loop.md")
    vol = _vol(workspace, fast_cfg)

    refused = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", [EffectBasisInput("data/loop.md", 1)]))

    body = refused.structuredContent
    assert (body["reason"], body["recover"]) == ("invalid_path", "fix_path")
    assert body["detail"].startswith("basis path 'data/loop.md': ")
    assert str(workspace) not in body["detail"]
    assert vol.get_effect_record(KEY) is None


def test_a_basis_link_into_coordinator_state_is_the_invalid_path_answer(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    (workspace / "data" / "state.md").symlink_to("../.coherence/tracked.yaml")
    vol = _vol(workspace, fast_cfg)

    refused = _do_effect_begin(
        vol, _config(workspace), EffectBeginCall(KEY, "abc", [EffectBasisInput("data/state.md", 1)])
    )

    assert (refused.structuredContent["reason"], refused.structuredContent["recover"]) == ("invalid_path", "fix_path")
    assert vol.get_effect_record(KEY) is None


def test_with_a_reconciler_named_the_settle_tool_answers_the_typed_reconciler_only_deny(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The coordinator starts naming a reconciler. The agent's begin is
    admitted, and its own settle is refused ``effect_reconciler_only``, a stop
    with the record's state: the tool stays listed and refuses, never settles."""
    _name_reconciler(workspace)
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False

    refused = _settle(vol)

    body = refused.structuredContent
    assert refused.isError is True
    assert (body["reason"], body["recover"], body["retryable"]) == ("effect_reconciler_only", _STOP, False)
    assert body["state"] == "unknown"
    assert vol.get_effect_record(KEY).state == "unknown"


def test_a_reconcilers_rejected_settle_releases_the_agent_that_fired_once_it_is_told(
    workspace: Path, fast_cfg: LifecycleConfig, capsys: pytest.CaptureFixture[str]
) -> None:
    """The agent fired and its own settle is refused, so it never records a
    failure itself; the reconciler settles the key ``rejected``. The begin sent
    next, once the agent is told that the key is settled, carries the
    reconciler's outcome, and its step stops the agent only until it is told
    that the effect did not happen. Without those two the allowed retry, which
    the coordinator admits, would never be sent."""
    _name_reconciler(workspace)
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False
    refused = _settle(vol)
    assert _answer(refused) == ("effect_reconciler_only", "unknown")
    assert "do not begin the key again until you are told that it is settled" in refused.structuredContent["next_step"]

    settled = coherence_effect.settle_main(
        ["--root", str(workspace), "--session", _RECONCILER_SESSION, "--rejected", "--evidence-digest", "e" * 64, KEY]
    )
    assert settled == 0, capsys.readouterr().err
    rejected = _begin(vol, workspace)
    retried = _begin(vol, workspace, key=f"{KEY}/2")

    assert _answer(rejected) == ("effect_key_rejected", "rejected")
    assert "have not found, or been told by your user or host, that it did not happen" in (
        rejected.structuredContent["next_step"]
    )
    assert _answer(retried) == (None, "unknown")


@pytest.mark.parametrize("tool", ["begin", "settle"])
def test_a_lost_begin_or_settle_answer_says_do_not_fire_and_begin_the_same_key_again(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """The coordinator fails mid-request (an HTTP 500, scripted): the tool
    answers ``commit_unconfirmed`` with ``recover=begin_again``, and its next
    step says not to fire and to begin the same key again, whose answer is the
    key's record. Prevents the shared read-then-retry words, which name no
    effect, and a fire on an answer that may have landed."""
    vol = _vol(workspace, fast_cfg)
    if tool == "settle":
        assert _begin(vol, workspace).isError is False
    _http_500(monkeypatch, f"/hooks/effect-{tool}")

    lost = _begin(vol, workspace) if tool == "begin" else _settle(vol)

    body = lost.structuredContent
    assert (body["reason"], body["recover"]) == ("commit_unconfirmed", _BEGIN_AGAIN)
    assert body["next_step"].startswith("Do not fire the effect")
    assert "Call swg_effect_begin" in body["next_step"] and "same key" in body["next_step"]


def _lose_answers_after_landing(monkeypatch: pytest.MonkeyPatch, route: str) -> None:
    """Pass each request to ``route`` to the coordinator, then answer an HTTP
    500 in place of what it said, as when a connection drops after the write."""
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        answer = real_post(endpoint, path, copy.deepcopy(payload), **kwargs)
        if path != route:
            return answer
        raise urllib.error.HTTPError(path, 500, "scripted", {}, io.BytesIO(b"{}"))  # type: ignore[arg-type]

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)


@pytest.mark.parametrize(
    ("payload", "reason"),
    [("abc", "effect_key_rejected"), ("abc, reworded", "effect_payload_mismatch")],
    ids=["same-payload", "reworded-payload"],
)
def test_after_a_lost_settle_the_probe_shows_the_outcome_another_caller_of_the_server_settled(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, payload: str, reason: str
) -> None:
    """One caller of the server fires, a second settles the same key
    ``rejected`` (the server takes it: its callers share one owner), and the
    first one's ``confirmed`` settle loses its answer. The begin sent next
    carries ``state=rejected``, reworded payload or not. An agent that read
    any settled state as its own would begin the retry key and fire a second
    time, so the next step has it compare the two outcomes."""
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False
    assert _settle(vol, "rejected", "the other caller found nothing yet").isError is False
    _lose_answers_after_landing(monkeypatch, "/hooks/effect-settle")

    lost = _settle(vol, "confirmed", "receipt 42")
    probe = _begin(vol, workspace, payload)

    assert lost.structuredContent["reason"] == "commit_unconfirmed"
    assert "If they differ, another caller of this server" in lost.structuredContent["next_step"]
    assert _answer(probe) == (reason, "rejected")


@pytest.mark.parametrize("tool", ["begin", "settle"])
def test_only_a_lost_answer_may_hide_a_record_and_the_same_call_again_answers_from_it(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """The coordinator writes the record and its answer is lost: the tool
    answers ``commit_unconfirmed`` with the record written. The identical call
    sent again answers from that record and writes nothing more, which is why
    a call that got no answer at all is sent again unchanged. Under another
    key it would be a second record of one effect."""
    vol = _vol(workspace, fast_cfg)
    if tool == "settle":
        assert _begin(vol, workspace).isError is False

    def call():
        return _begin(vol, workspace) if tool == "begin" else _settle(vol)

    with monkeypatch.context() as lossy:
        _lose_answers_after_landing(lossy, f"/hooks/effect-{tool}")
        lost = call()
    landed = vol.get_effect_record(KEY)
    again = call()

    state, reason = {
        "begin": ("unknown", "effect_outcome_unknown"),
        "settle": ("confirmed", "effect_already_settled"),
    }[tool]
    assert _answer(lost)[0] == "commit_unconfirmed"
    assert landed.state == state
    assert _answer(again) == (reason, state)
    assert vol.get_effect_record(KEY) == landed


def test_every_other_refused_begin_or_settle_leaves_the_records_as_they_were(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each effect reason the two tools answer, a bad path, a refused caller
    and no coordinator, met with an unsettled, a confirmed and a rejected key
    stored: no record changes and none is added. The descriptions say that
    only ``commit_unconfirmed`` may have recorded anything, and an agent
    resends or reports on the strength of it. ``effect_record_unsupported`` is
    scripted; the refused caller presents another session's principal."""
    vol, other = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    config = _config(workspace)
    keys = {"open": None, "done": "confirmed", "undone": "rejected"}
    for key, outcome in keys.items():
        assert _begin(vol, workspace, key=key).isError is False
        assert outcome is None or _settle(vol, outcome, key=key).isError is False
    moved = _basis_from_read(vol, workspace)
    assert _do_write(vol, config, PLAN, "plan v2").isError is False

    def begin_with(basis: list[EffectBasisInput]):
        return _do_effect_begin(vol, config, EffectBeginCall("new", "abc", basis))

    def unsupported(call):
        with monkeypatch.context() as scripted:
            scripted.setattr(
                coherent_volume_module, "_coordinator_post",
                lambda *_args, **_kwargs: {"ok": False, "reason": "effect_record_unsupported"},
            )
            return call()

    def unattached(call):
        with monkeypatch.context() as detached:
            detached.setattr(vol, "_endpoint", None)
            return call()

    def foreign(call):
        with monkeypatch.context() as other_caller:
            other_caller.setattr(vol, "_claim_outcome", vol._claim_outcome)
            other_caller.setattr(vol, "_principal", "X" * 43)
            other_caller.setattr(vol, "_mint_nonce", "Z" * 43)
            return call()

    current = _basis_from_read(vol, workspace)
    calls = {
        "effect_outcome_unknown": lambda: _begin(vol, workspace, key="open"),
        "effect_already_confirmed": lambda: _begin(vol, workspace, key="done"),
        "effect_key_rejected": lambda: _begin(vol, workspace, key="undone"),
        "effect_payload_mismatch": lambda: _begin(vol, workspace, "abd", key="done"),
        "effect_basis_stale": lambda: begin_with(moved),
        "effect_basis_stale (no owner_generation)": lambda: begin_with(
            [EffectBasisInput(PLAN, current[0].version, registration=current[0].registration)]
        ),
        "effect_input_invalid": lambda: begin_with([EffectBasisInput(PLAN, 0)]),
        "invalid_path": lambda: begin_with([EffectBasisInput("../x.md", 1)]),
        "effect_record_unsupported": lambda: unsupported(lambda: begin_with(current)),
        "coordinator_unavailable": lambda: unattached(lambda: begin_with(current)),
        "caller_principal_foreign": lambda: foreign(lambda: begin_with(current)),
        "effect_not_found": lambda: _settle(vol, key="new"),
        "effect_not_owner": lambda: _settle(other, key="open"),
        "effect_already_settled": lambda: _settle(vol, "rejected", key="done"),
        "effect_input_invalid (settle)": lambda: _settle(vol, "done", key="open"),
        "effect_record_unsupported (settle)": lambda: unsupported(lambda: _settle(vol, key="open")),
        "coordinator_unavailable (settle)": lambda: unattached(lambda: _settle(vol, key="open")),
        "caller_principal_foreign (settle)": lambda: foreign(lambda: _settle(vol, key="open")),
    }
    stored = {key: vol.get_effect_record(key) for key in (*keys, "new")}
    assert [record and record.state for record in stored.values()] == ["unknown", "confirmed", "rejected", None]

    for case, call in calls.items():
        refused = call()
        assert refused.isError is True, case
        assert _answer(refused)[0] == case.split(" ")[0], case
        assert {key: vol.get_effect_record(key) for key in stored} == stored, case
    reached = {case.split(" ")[0] for case in calls}
    # A coordinator that names a reconciler refuses every settle; its own test
    # reads the record after it.
    assert EFFECT_REASONS - reached == {"effect_reconciler_only"}


def test_a_settle_that_never_lands_keeps_the_probe_at_outcome_unknown(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every settle fails before it is written (scripted), and each probe
    begin answers ``effect_outcome_unknown``, which on its own says to settle
    again. Nothing in the answers ends that round, so the step stops an agent
    whose earlier settle of the key was lost too."""
    vol = _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False
    _http_500(monkeypatch, "/hooks/effect-settle")

    rounds = [(_answer(_settle(vol))[0], _answer(_begin(vol, workspace))) for _ in range(3)]

    assert rounds == [("commit_unconfirmed", ("effect_outcome_unknown", "unknown"))] * 3
    assert "If an earlier settle of this key also answered commit_unconfirmed, stop here" in (
        _settle(vol).structuredContent["next_step"]
    )


def test_another_sessions_settle_is_refused_while_a_retry_key_would_be_admitted(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """A second session finds nothing at the target and settles the first
    one's key ``rejected``: ``effect_not_owner``, and the key stays unknown.
    The retry key is unused, so its begin is admitted while the first session
    may still be firing. That is why the outcome-unknown step ties the retry
    key to a settle that answered ``state=rejected``."""
    vol, other = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    assert _begin(vol, workspace).isError is False

    refused = _settle(other, "rejected", "nothing at the target")
    retried = _begin(other, workspace, key=f"{KEY}/2")

    assert _answer(refused) == ("effect_not_owner", "unknown")
    assert _answer(retried) == (None, "unknown")
    assert vol.get_effect_record(KEY).state == "unknown"


def test_after_a_lost_settle_a_key_with_no_record_is_admitted_or_refused_stale(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A record that is gone, as after a restart on a store kept in memory
    (here: a key this coordinator never recorded, whose settle answer is
    lost). The begin sent next is refused ``effect_basis_stale`` when an input
    moved and admitted otherwise; neither says the effect may have fired, so
    the lost-settle step does."""
    vol = _vol(workspace, fast_cfg)
    old_basis = _basis_from_read(vol, workspace)
    _http_500(monkeypatch, "/hooks/effect-settle")
    lost = _settle(vol)
    assert _do_write(vol, _config(workspace), PLAN, "plan v2").isError is False

    stale = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", old_basis))
    admitted = _begin(vol, workspace)

    assert "or refused effect_basis_stale, the key's record was lost" in lost.structuredContent["next_step"]
    assert (_answer(stale), _answer(admitted)) == (("effect_basis_stale", None), (None, "unknown"))
    assert "already sent a settle for this key" in admitted.content[0].text


# --- inputs ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("call", "input_name"),
    [
        (EffectBeginCall(KEY, "abc", [EffectBasisInput(PLAN, 0)]), "basis"),
        (EffectBeginCall(KEY, "a\ud800b", [EffectBasisInput(PLAN, 1)]), "payload"),
        (EffectSettleCall(KEY, "confirmed", "x\udfffy"), "evidence"),
        (EffectSettleCall(KEY, "done", "receipt"), "settled_as"),
    ],
    ids=["version-zero", "payload-lone-surrogate", "evidence-lone-surrogate", "unknown-outcome"],
)
def test_an_input_outside_its_bounds_answers_the_typed_fix_input_deny_naming_it(
    workspace: Path, fast_cfg: LifecycleConfig, call: EffectBeginCall | EffectSettleCall, input_name: str
) -> None:
    """Each input the server or the coordinator refuses answers
    ``effect_input_invalid`` with ``recover=fix_input`` and the input's name,
    nothing recorded. Prevents a raw validation error, or a lone surrogate
    hashed in some form no other tool reproduces."""
    vol = _vol(workspace, fast_cfg)
    if isinstance(call, EffectSettleCall):
        assert _begin(vol, workspace).isError is False

    if isinstance(call, EffectBeginCall):
        refused = _do_effect_begin(vol, _config(workspace), call)
    else:
        refused = _do_effect_settle(vol, call)

    body = refused.structuredContent
    assert (body["reason"], body["recover"], body["input"]) == ("effect_input_invalid", _FIX_INPUT, input_name)
    expected_state = "unknown" if isinstance(call, EffectSettleCall) else None
    record = vol.get_effect_record(KEY)
    assert (record.state if record else None) == expected_state


def test_a_basis_path_outside_the_workspace_is_the_invalid_path_answer_every_tool_gives(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    vol = _vol(workspace, fast_cfg)

    refused = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", [EffectBasisInput("../x.md", 1)]))

    assert (refused.structuredContent["reason"], refused.structuredContent["recover"]) == ("invalid_path", "fix_path")
    assert refused.structuredContent["next_step"].startswith("Do not fire the effect: this swg_effect_begin was not")
    assert "The detail names the basis path and says what is wrong with it" in refused.structuredContent["next_step"]
    assert vol.get_effect_record(KEY) is None


_LONG_FOLDER = "data/\n" + "a" * 220


@pytest.mark.parametrize("path, names", [
    ("../x.md", "basis path '../x.md': path "),
    ("data/a\nb.md", "basis path 'data/a\\nb.md': path "),
    (f"{_LONG_FOLDER}/../x.md", f"basis member 1 (counted from 0), whose path starts with {_LONG_FOLDER[:200]!r}: path "),
], ids=["short", "escaped", "long"])
def test_an_invalid_path_refusal_names_which_basis_path_it_refuses(
    workspace: Path, fast_cfg: LifecycleConfig, path: str, names: str
) -> None:
    """A basis can hold several paths. The refused one is named as the agent
    passed it, escaped; a long one by its place, since a cut path was never
    passed and can be the start of an accepted one too."""
    vol = _vol(workspace, fast_cfg)
    basis = [*_basis_from_read(vol, workspace), EffectBasisInput(path, 1)]

    body = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", basis)).structuredContent

    assert body["reason"] == "invalid_path"
    assert body["detail"].startswith(names)
    assert vol.get_effect_record(KEY) is None


async def _settle_over_stdio(root: Path, logs: Path, settled_as: str) -> ToolAnswer:
    """A host begins a key and settles it with ``settled_as``."""
    async with stdio_servers(root, logs) as start:
        server = await start("host")
        read = (await server.call("swg_read", path=PLAN)).structured
        member = {"path": PLAN, "version": read["version"], "owner_generation": read["owner_generation"]}
        begun = await server.call("swg_effect_begin", key=KEY, payload="abc", basis=[member])
        assert begun.is_error is False, begun
        return await server.call("swg_effect_settle", key=KEY, settled_as=settled_as, evidence="receipt")


def test_a_host_that_sends_an_outcome_outside_the_enum_gets_the_typed_refusal(
    tmp_path: Path, workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The schema publishes the two outcomes, and any other string still
    reaches the settle, which answers with a reason and a step and does not
    repeat it. A framework that checked the enum itself would answer an agent
    in untyped text with no word about firing again."""
    vol = _vol(workspace, fast_cfg)

    answer = asyncio.run(_settle_over_stdio(workspace, tmp_path, "done-for-now"))

    body = answer.structured
    assert (body["reason"], body["recover"], body["input"]) == ("effect_input_invalid", _FIX_INPUT, "settled_as")
    assert "Do not fire the effect again" in body["next_step"]
    assert "done-for-now" not in json.dumps(body) + " ".join(answer.texts)
    assert vol.get_effect_record(KEY).state == "unknown"


def _members(vol: CoherentVolume, root: Path, count: int) -> list[EffectBasisInput]:
    """``count`` inputs, each a file of its own that the server has read."""
    members = []
    for number in range(count):
        path = f"data/input-{number}.md"
        (root / path).write_text("v1")
        members.extend(_read_as_basis(vol, root, path))
    return members


@pytest.mark.parametrize("count, admitted", [(0, False), (1, True), (64, True), (65, False)])
def test_a_basis_takes_one_to_sixty_four_inputs(
    workspace: Path, fast_cfg: LifecycleConfig, count: int, admitted: bool
) -> None:
    """The bound the begin description gives, at each edge."""
    vol = _vol(workspace, fast_cfg)

    begun = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", _members(vol, workspace, count)))

    assert begun.isError is not admitted
    assert begun.structuredContent.get("input") == (None if admitted else "basis")
    assert (vol.get_effect_record(KEY) is not None) is admitted


def test_a_basis_takes_each_file_once(workspace: Path, fast_cfg: LifecycleConfig) -> None:
    vol = _vol(workspace, fast_cfg)
    twice = _members(vol, workspace, 1) * 2

    refused = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", twice))

    assert _answer(refused) == ("effect_input_invalid", None)
    assert vol.get_effect_record(KEY) is None


def test_an_input_the_agent_read_at_version_zero_is_reported_never_repaired(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """``swg_read`` gives a file that is not managed version 0. No version
    makes the begin accept it, and a begin without it is admitted, so the
    answer forbids both. An input with another bad value keeps the step that
    says to fix it."""
    (workspace / "notes.md").write_text("n1")
    vol, config = _vol(workspace, fast_cfg), _config(workspace)
    version = _do_read(vol, config, "notes.md").structuredContent["version"]
    managed = _basis_from_read(vol, workspace)

    def begin(basis: list[EffectBasisInput]) -> dict:
        return _do_effect_begin(vol, config, EffectBeginCall(KEY, "abc", basis)).structuredContent

    refused = begin([*managed, EffectBasisInput("notes.md", version)])
    repaired = begin([*managed, EffectBasisInput("notes.md", 1, owner_generation=0)])
    negative = begin([EffectBasisInput(PLAN, -1)])

    assert version == 0
    assert (refused["reason"], refused["recover"], refused["input"]) == ("effect_input_invalid", _FIX_INPUT, "basis")
    assert "Do not change its version, and do not leave it out on your own" in refused["next_step"]
    assert "basis member 1 (counted from 0) is at version 0" in refused["detail"]
    assert repaired["reason"] == "effect_input_invalid"
    assert "Fix that input" in negative["next_step"]
    assert "basis member 0 (counted from 0) is outside its bounds" in negative["detail"]
    assert vol.get_effect_record(KEY) is None
    assert begin(managed)["state"] == "unknown", "a begin without the input is admitted"


def test_a_managed_input_sent_at_version_zero_begins_once_it_is_read(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """An agent that took a managed file's text from somewhere else may send
    version 0 for it, and another writer may have changed the file by then.
    The answer sends the agent to swg_read, and to decide again from that
    read, before it speaks of a file that is not managed. The begin then
    succeeds."""
    vol, config = _vol(workspace, fast_cfg), _config(workspace)

    def begin(basis: list[EffectBasisInput]) -> dict:
        return _do_effect_begin(vol, config, EffectBeginCall(KEY, "abc", basis)).structuredContent

    refused = begin([EffectBasisInput(PLAN, 0)])
    step = refused["next_step"]

    assert (refused["reason"], refused["input"]) == ("effect_input_invalid", "basis")
    read_first = (
        "If no swg_read returned this version 0, swg_read the path, decide again from what it returns, and "
        "begin again with that."
    )
    assert step.index(read_first) < step.index("An input that swg_read returned at version 0 is not managed")
    assert begin(_basis_from_read(vol, workspace))["state"] == "unknown"


def test_an_unattached_server_answers_a_begin_with_do_not_fire(workspace: Path, fast_cfg: LifecycleConfig) -> None:
    vol = _vol(workspace, fast_cfg)
    basis = _basis_from_read(vol, workspace)
    vol._endpoint = None

    refused = _do_effect_begin(vol, _config(workspace), EffectBeginCall(KEY, "abc", basis)).structuredContent

    assert (refused["reason"], refused["recover"]) == ("coordinator_unavailable", "retry_later")
    assert refused["next_step"].startswith("Do not fire the effect: this swg_effect_begin was not admitted.")
    assert "send the same begin again later" in refused["next_step"]


def test_an_unattached_server_answers_a_settle_with_do_not_fire_again(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    vol = _vol(workspace, fast_cfg)
    vol._endpoint = None

    refused = _do_effect_settle(vol, EffectSettleCall(KEY, "confirmed", "receipt")).structuredContent

    assert (refused["reason"], refused["recover"]) == ("coordinator_unavailable", "retry_later")
    assert refused["next_step"].startswith(
        "Do not fire the effect again, and do not take its outcome as recorded."
    )
    assert "send the same settle again later" in refused["next_step"]


# --- swg_read gives what a basis needs ---------------------------------------


def test_swg_read_reports_the_registration_a_basis_read_of_the_file_records(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The read carries the registration of the row its version was read
    from, the one another session's basis read of the file records, before
    and after a write. Prevents a basis an agent can only build without
    registrations, which cannot see its input deleted and registered again."""
    vol = _vol(workspace, fast_cfg)
    config = _config(workspace)

    before = _do_read(vol, config, PLAN).structuredContent
    assert before["registration"] == _vol(workspace, fast_cfg).read_for_basis(PLAN)[1].registration
    assert _do_write(vol, config, PLAN, "plan v2").isError is False
    after = _do_read(vol, config, PLAN).structuredContent

    assert after["registration"] == _vol(workspace, fast_cfg).read_for_basis(PLAN)[1].registration


@pytest.mark.parametrize("reported", ["absent", "null"])
def test_swg_read_has_no_registration_key_when_the_coordinator_reports_none(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, reported: str
) -> None:
    """A read answer with no registration (scripted: as the Claude Code
    plugin's coordinator answers) or a null one, after a read that reported
    one: the read has no ``registration`` key, neither a null an agent would
    pass on in a basis nor the earlier read's value."""
    vol = _vol(workspace, fast_cfg)
    config = _config(workspace)
    assert "registration" in _do_read(vol, config, PLAN).structuredContent, "control: the first read reports one"
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        answer = real_post(endpoint, path, payload, **kwargs)
        if path == "/hooks/pre-read" and isinstance(answer, dict):
            answer.pop("registration", None)
            if reported == "null":
                answer["registration"] = None
        return answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)

    read = _do_read(vol, config, PLAN)

    assert read.isError is False
    assert "registration" not in read.structuredContent


# --- an input the coordinator did not confirm ----------------------------------


_NOTE = "notes/a.md"


def _begin_on(vol: CoherentVolume, root: Path, basis: list[EffectBasisInput], payload: str = "abc"):
    return _do_effect_begin(vol, _config(root), EffectBeginCall(KEY, payload, basis))


def _without_generation(basis: list[EffectBasisInput]) -> list[EffectBasisInput]:
    return [EffectBasisInput(item.path, item.version, registration=item.registration) for item in basis]


def _commit_the_disk_refused(root: Path, vol: CoherentVolume) -> tuple[str, str]:
    """A compare-and-swap recorded as version 2 whose bytes never reached disk."""
    version = _do_read(vol, _config(root), PLAN).structuredContent["version"]

    def refuse(*_args: object, **_kwargs: object) -> object:
        raise OSError(28, "No space left on device")

    with pytest.MonkeyPatch.context() as full_disk:
        full_disk.setattr(vol, "_atomic_write", refuse)
        refused = _do_write_cas(vol, _config(root), {}, PLAN, version, "plan v2")
    assert refused.structuredContent["reason"] == "io_error"
    return PLAN, "plan v1"


def _edit_outside_after_own_write(root: Path, vol: CoherentVolume) -> tuple[str, str]:
    assert _do_write(vol, _config(root), PLAN, "plan v2").isError is False
    (root / PLAN).write_text("outside")
    return PLAN, "outside"


def _edit_outside_an_unmanaged_file(root: Path, vol: CoherentVolume) -> tuple[str, str]:
    """A file the workspace tracks and this server does not manage."""
    assert _do_read(vol, _config(root), _NOTE).isError is False
    assert _do_write(vol, _config(root), _NOTE, "n2").isError is False
    (root / _NOTE).write_text("outside")
    return _NOTE, "outside"


@pytest.mark.parametrize(
    "arrange", [_commit_the_disk_refused, _edit_outside_after_own_write, _edit_outside_an_unmanaged_file]
)
def test_a_begin_on_a_read_that_is_not_the_version_it_names_records_nothing(
    workspace: Path, fast_cfg: LifecycleConfig, arrange
) -> None:
    """``swg_read`` can answer version 2 with bytes that are not version 2's,
    and marks such a read only by a null ``owner_generation``. A begin that
    names it would leave a record saying that the effect was decided on
    content the agent never saw."""
    (workspace / "notes").mkdir()
    (workspace / _NOTE).write_text("n1")
    (workspace / ".coherence").mkdir(mode=0o700)
    (workspace / ".coherence" / "tracked.yaml").write_text("- notes/**\n")
    vol = _vol(workspace, fast_cfg)
    path, content = arrange(workspace, vol)
    read = _do_read(vol, _config(workspace), path).structuredContent
    assert (read["content"], read["version"], read["owner_generation"]) == (content, 2, None), "control: the read"

    refused = _begin_on(vol, workspace, _read_as_basis(vol, workspace, path)).structuredContent

    assert (refused["reason"], refused["recover"], refused["retryable"]) == ("effect_basis_stale", _REREAD, False)
    assert [(item["path"], item["owner_generation"]) for item in refused["stale_members"]] == [(path, None)]
    assert vol.get_effect_record(KEY) is None


def test_after_a_peers_commit_a_reacquire_and_a_read_give_a_begin_the_gate_agrees_with(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """A peer's commit leaves every read of this session without a
    generation, on the right bytes, until it reacquires. ``swg_gate`` refuses
    such a read, so a begin that admitted it would leave the key of an effect
    that was never fired. The first number after a reacquire is 0, which is a
    generation and not a missing one."""
    vol, peer = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    config = _config(workspace)
    _basis_from_read(vol, workspace)
    _basis_from_read(peer, workspace)
    assert _do_write(peer, config, PLAN, "plan v2").isError is False

    refused, read_again = _begin(vol, workspace), _begin(vol, workspace)
    assert _do_reacquire(vol, config, PLAN).isError is False
    (member,) = _basis_from_read(vol, workspace)
    begun = _begin_on(vol, workspace, [member])

    assert (_answer(refused), _answer(read_again)) == (("effect_basis_stale", None),) * 2
    assert member.owner_generation == 0
    assert (begun.isError, begun.structuredContent["state"]) == (False, "unknown")
    assert _do_gate(vol, config, PLAN, member.version, member.owner_generation).isError is False


@pytest.mark.parametrize(
    "settled_as, payload, reason, state",
    [
        (None, "abc", "effect_outcome_unknown", "unknown"),
        ("confirmed", "abc", "effect_already_confirmed", "confirmed"),
        ("rejected", "abc", "effect_key_rejected", "rejected"),
        ("confirmed", "abd", "effect_payload_mismatch", "confirmed"),
    ],
)
def test_a_recorded_key_answers_by_its_record_when_an_input_has_no_generation(
    workspace: Path, fast_cfg: LifecycleConfig, settled_as: str | None, payload: str, reason: str, state: str
) -> None:
    """An agent told only that its input is stale would not learn that an
    earlier attempt under the key may have fired."""
    vol = _vol(workspace, fast_cfg)
    basis = _basis_from_read(vol, workspace)
    assert _begin_on(vol, workspace, basis).isError is False
    assert settled_as is None or _settle(vol, settled_as).isError is False

    refused = _begin_on(vol, workspace, _without_generation(basis), payload)

    assert _answer(refused) == (reason, state)


def test_only_the_inputs_with_no_generation_are_listed_under_the_path_the_agent_passed(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    (workspace / _LINK).symlink_to("plan.md")
    (workspace / "data" / "other.md").write_text("o")
    vol = _vol(workspace, fast_cfg)
    other = _read_as_basis(vol, workspace, "data/other.md")
    linked = _without_generation(_read_as_basis(vol, workspace, _LINK))

    refused = _begin_on(vol, workspace, [*other, *linked]).structuredContent

    assert [item["path"] for item in refused["stale_members"]] == [_LINK]
    assert "owner_generation is null" in refused["detail"]
    assert vol.get_effect_record(KEY) is None


def test_a_path_and_a_version_alone_are_not_an_input(workspace: Path, fast_cfg: LifecycleConfig) -> None:
    vol = _vol(workspace, fast_cfg)
    (member,) = _basis_from_read(vol, workspace)

    refused = _begin_on(vol, workspace, [EffectBasisInput(PLAN, member.version)])

    assert _answer(refused) == ("effect_basis_stale", None)
    assert vol.get_effect_record(KEY) is None


def test_a_begin_without_the_registration_its_read_returned_is_refused_and_told_to_pass_it(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """The file was edited outside, the read of it refused, and the edit
    undone. Nothing has moved since the next read, and its generation is a
    number, so an agent told only of those two causes would find neither. The
    registration alone tells that read from the refused one."""
    vol, config = _vol(workspace, fast_cfg), _config(workspace)
    assert _do_write(vol, config, PLAN, "plan v2").isError is False
    assert _do_reacquire(vol, config, PLAN).isError is False
    (workspace / PLAN).write_text("outside")
    assert _do_read(vol, config, PLAN).structuredContent["reason"] == "stale_view"
    (workspace / PLAN).write_text("plan v2")
    (member,) = _basis_from_read(vol, workspace)
    assert (member.version, member.registration is None) == (2, False), "control: the read"
    assert member.owner_generation is not None, "control: the read"
    without = replace(member, registration=None)

    refused = _begin_on(vol, workspace, [without]).structuredContent
    as_the_step_says = _do_effect_begin(vol, config, EffectBeginCall(KEY, "abc", [member]))

    assert (refused["reason"], refused["stale_members"][0]["registration"]) == ("effect_basis_stale", None)
    assert "or was passed with owner_generation null or left out, or without the registration its read returned" in (
        refused["next_step"]
    )
    assert "passing each input, its registration included, exactly as its own last read returned it" in (
        refused["next_step"]
    )
    assert _answer(as_the_step_says) == (None, "unknown")


def test_one_more_read_also_admits_a_begin_without_the_registration(workspace: Path, fast_cfg: LifecycleConfig) -> None:
    """The step's first act alone ends the refusal too, so an agent that drops
    the registration again is not sent round."""
    vol, config = _vol(workspace, fast_cfg), _config(workspace)
    assert _do_read(vol, config, PLAN).isError is False
    (workspace / PLAN).write_text("outside")
    assert _do_read(vol, config, PLAN).structuredContent["reason"] == "stale_view"
    (workspace / PLAN).write_text("plan v1")

    refused, admitted = (
        _begin_on(vol, workspace, [replace(_basis_from_read(vol, workspace)[0], registration=None)]) for _ in range(2)
    )

    assert (_answer(refused), _answer(admitted)) == (("effect_basis_stale", None), (None, "unknown"))


def test_a_coordinator_that_keeps_no_effect_records_says_so_when_an_input_has_no_generation(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Such a coordinator (scripted) may report no generation for any read,
    and no reread would give one: the agent has to learn the true cause."""
    vol = _vol(workspace, fast_cfg)
    basis = _without_generation(_basis_from_read(vol, workspace))
    monkeypatch.setattr(
        coherent_volume_module, "_coordinator_post",
        lambda *_args, **_kwargs: {"ok": False, "reason": "effect_record_unsupported"},
    )

    assert _answer(_begin_on(vol, workspace, basis))[0] == "effect_record_unsupported"


def _cut_short(monkeypatch: pytest.MonkeyPatch, route: str) -> None:
    """Answer ``route`` as a coordinator too busy to finish a read in time."""
    real_post = coherent_volume_module._coordinator_post
    monkeypatch.setattr(
        coherent_volume_module, "_coordinator_post",
        lambda endpoint, path, payload, **kwargs: {"ok": False, "degraded": True}
        if path == route else real_post(endpoint, path, payload, **kwargs),
    )


@pytest.mark.parametrize("fail", [_http_500, _cut_short])
def test_a_record_that_could_not_be_read_is_never_an_unused_key(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, fail
) -> None:
    """``effect_basis_stale`` says that the key is still unused, which only
    the key's record can tell. The failed read of it is scripted. It ran
    nothing, so the agent is told to make the call once more, not to stop
    until a person answers."""
    vol = _vol(workspace, fast_cfg)
    basis = _without_generation(_basis_from_read(vol, workspace))
    fail(monkeypatch, "/hooks/effect-record")

    refused = _begin_on(vol, workspace, basis).structuredContent

    assert (refused["reason"], refused["recover"]) == ("coordinator_failed", "stop_and_report")
    assert refused["next_step"].startswith("Do not fire the effect")
    assert "Make the same call once more after a few seconds" in refused["next_step"]


def test_the_stale_step_orders_the_reads_and_ends(workspace: Path, fast_cfg: LifecycleConfig) -> None:
    """Reading again never clears a null generation, and one from an earlier
    read is admitted with the later version, so the step names the reacquire,
    forbids the older number and stops an agent whose input stays null."""
    vol = _vol(workspace, fast_cfg)
    basis = _without_generation(_basis_from_read(vol, workspace))

    step = _begin_on(vol, workspace, basis).structuredContent["next_step"]

    in_order = (
        "Do not fire the effect", "the key is still unused", "swg_read each", "swg_reacquire",
        "swg_read every input", "begin again with the same key", "at most twice more", "report the key",
        "a fourth time, stop too: do not fire, and report the key and the inputs that keep moving",
    )
    assert [step.count(words) > 0 for words in in_order] == [True] * len(in_order)
    assert [step.index(words) for words in in_order] == sorted(step.index(words) for words in in_order)
    assert (
        "do not leave one out unless your user or host says to, and do not take a number from an earlier read"
    ) in step


def test_the_stale_step_stops_an_agent_whose_input_was_deleted(workspace: Path, fast_cfg: LifecycleConfig) -> None:
    """The read of a deleted file is refused with no step of its own, and
    reading again never changes that."""
    vol, peer = _vol(workspace, fast_cfg), _vol(workspace, fast_cfg)
    config = _config(workspace)
    basis = _basis_from_read(vol, workspace)
    _basis_from_read(peer, workspace)
    assert _do_write(peer, config, PLAN, "plan v2").isError is False
    (workspace / PLAN).unlink()

    step = _begin_on(vol, workspace, basis).structuredContent["next_step"]
    read = _do_read(vol, config, PLAN).structuredContent

    assert (read["reason"], "next_step" in read) == ("file_not_found", False)
    assert (
        "or a read is refused with no next_step (file_not_found: no file is at that path) or refused again after you "
        "followed its next_step, stop: do not fire, and report the key and that path"
    ) in step


def test_the_begin_tool_says_that_an_input_with_no_generation_is_refused() -> None:
    """In the description, which lists the refusals, and in the input's own
    schema text, which some hosts show in its place."""
    (tool,) = [tool for tool in asyncio.run(build_server().list_tools()) if tool.name == "swg_effect_begin"]

    assert (
        "an input moved, has no owner_generation or lacks the registration its read returned, as stale_members lists"
    ) in " ".join(tool.description.split())
    assert "An input whose owner_generation is null or left out is refused" in " ".join(
        tool.inputSchema["$defs"]["EffectBasisInput"]["description"].split()
    )


# --- end to end ----------------------------------------------------------------


def test_a_begin_then_a_cas_conflict_that_remints_the_attempt_then_the_owners_settle_is_settled(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    """Begin with a basis from swg_read, lose a compare-and-set (which starts
    a new attempt of this session), then settle: the settle is the owner's and
    is taken. Prevents an owner keyed on the attempt, which would refuse the
    session's own settle after any re-mint."""
    vol = _vol(workspace, fast_cfg)
    config = _config(workspace)
    assert _do_write(vol, config, PLAN, "plan v2").isError is False
    begun = _begin(vol, workspace)
    attempt = vol.incarnation

    conflict = _do_write_cas(vol, config, {}, PLAN, 1, "plan from a stale read")
    settled = _settle(vol, "rejected", "the provider has no such message")

    assert begun.structuredContent["state"] == "unknown"
    assert conflict.isError is True and conflict.structuredContent["reason"] == "version_mismatch"
    assert vol.incarnation != attempt
    assert settled.structuredContent == {"key": KEY, "state": "rejected"}
