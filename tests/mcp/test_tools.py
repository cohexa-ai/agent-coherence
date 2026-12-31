"""Unit 4 — swg_read / swg_write / swg_reacquire against a real coordinator.

Tests drive the sync ``_do_*`` helpers (the tool logic) with real
``CoherentVolume`` instances + a real loopback coordinator, so the contract is
exercised end-to-end without a FastMCP client. The headline is the sequential
deny→reacquire→write loop; the rest is fail-closed + edge coverage + the honesty
surface (SC4).
"""

from __future__ import annotations

import ast
import asyncio
import inspect
import re
import sys
import time
from collections.abc import Iterable
from dataclasses import replace
from pathlib import Path
from typing import get_args

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import CallToolResult

import ccs.mcp.deny as deny
import ccs.mcp.server as server_module
import ccs.mcp.status as status_module
from ccs.adapters.claude_code.coordinator_server import session_to_agent_id
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.exceptions import (
    CALLER_PRINCIPAL_REASONS,
    EFFECT_BEGIN_REFUSAL_REASONS,
    EFFECT_SETTLE_REFUSAL_REASONS,
    HANDOFF_TRANSFER_REFUSAL_REASONS,
    HOLD_CONTENT_CLAIM_ABSENT,
    WORKSPACE_LINK_KIND,
    CallerPrincipalRefused,
    CasRetriesExhausted,
    CasUnissuable,
    CasVersionConflict,
    CoherenceDirRefused,
    CoherenceError,
    CommitEpochRefused,
    CommitLanding,
    EffectInputInvalid,
    EffectRecordUnsupported,
    GiverFenced,
    InternalConcurrencyError,
    LinkOutOfManaged,
    OtherHolder,
    RedirectRefused,
    StaleView,
    ViewWedged,
    WorkspacePathRefused,
)
from ccs.mcp.deny import (
    cas_exhausted_result,
    coordinator_unavailable_result,
    deny_result,
    effect_deny_result,
    effect_refusal_result,
    effect_unavailable_result,
    effect_unmanaged_input_result,
    gate_deny_result,
    handoff_deny_result,
    handoff_transfer_refusal_result,
    handoff_verb_refusal_result,
    read_deny_result,
    release_deny_result,
    write_deny_result,
)
from ccs.mcp.server import (
    _READ_DESC,
    _STATUS_DESC,
    _WRITE_DESC,
    INSTRUCTIONS,
    _do_gate,
    _do_reacquire,
    _do_read,
    _do_write,
    _do_write_cas,
    build_server,
)
from ccs.mcp.session import OnHeld, SessionConfig

_SRC = Path(__file__).resolve().parents[2] / "src"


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


def _seed(tmp_path: Path, rel: str = "data/shared.txt", content: bytes = b"v1") -> Path:
    target = tmp_path / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return target


def _vol(tmp_path: Path, cfg: LifecycleConfig) -> CoherentVolume:
    return CoherentVolume(tmp_path, managed=("data/**",), on_error="strict", config=cfg)


def _config(tmp_path: Path) -> SessionConfig:
    return SessionConfig(root=tmp_path.resolve(), managed=("data/**",))


# --- happy + the headline sequential loop ------------------------------------


def test_read_then_write_happy(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    target = _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        read = _do_read(vol, config, "data/shared.txt")
        assert read.isError is False
        assert read.structuredContent["content"] == "v1"
        assert isinstance(read.structuredContent["version"], int)

        wrote = _do_write(vol, config, "data/shared.txt", "v2")
        assert wrote.isError is False
        assert target.read_bytes() == b"v2"
    finally:
        stop_coordinator(tmp_path)


def test_sequential_deny_reacquire_write_loop(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """read v → peer commits v+1 → swg_write(stale_view) → swg_reacquire(v+1) →
    swg_write(from those bytes) ok. The lost update is denied, not silent."""
    target = _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol_a = _vol(tmp_path, fast_cfg)
    vol_b = _vol(tmp_path, fast_cfg)
    try:
        assert _do_read(vol_a, config, "data/shared.txt").structuredContent["content"] == "v1"

        # Peer B commits v2 → A goes INVALID.
        _do_read(vol_b, config, "data/shared.txt")
        assert _do_write(vol_b, config, "data/shared.txt", "v2-from-b").isError is False

        # A's stale write is DENIED with the recoverable stale_view terminal.
        denied = _do_write(vol_a, config, "data/shared.txt", "v2-from-a")
        assert denied.isError is True
        assert denied.structuredContent["reason"] == "stale_view"
        assert denied.structuredContent["recover"] == "reacquire"
        assert denied.structuredContent["retryable"] is True
        assert target.read_bytes() == b"v2-from-b"  # A's stale write did NOT land

        # A reacquires → fresh bytes, then writes FROM them → ok.
        reacq = _do_reacquire(vol_a, config, "data/shared.txt")
        assert reacq.isError is False
        assert reacq.structuredContent["content"] == "v2-from-b"
        assert "version lineage" in reacq.structuredContent["note"]

        wrote = _do_write(vol_a, config, "data/shared.txt", "v3-from-a")
        assert wrote.isError is False
        assert target.read_bytes() == b"v3-from-a"
    finally:
        stop_coordinator(tmp_path)


# --- fail-closed -------------------------------------------------------------


def test_write_unattached_fails_closed_no_disk_write(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """A mid-session endpoint loss must fail closed BEFORE the adapter's
    best-effort unversioned write — coordinator_unavailable, disk untouched."""
    target = _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        vol._endpoint = None  # simulate a post-construction endpoint loss
        result = _do_write(vol, config, "data/shared.txt", "should-not-land")
        assert result.isError is True
        assert result.structuredContent["reason"] == "coordinator_unavailable"
        assert target.read_bytes() == b"v1"  # NO disk write
    finally:
        stop_coordinator(tmp_path)


# --- edges -------------------------------------------------------------------


def test_read_invalid_path_is_non_deny_error(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        result = _do_read(vol, config, "../escape")
        assert result.isError is True
        assert result.structuredContent["reason"] == "invalid_path"
        assert result.structuredContent["reason"] != "stale_view"
    finally:
        stop_coordinator(tmp_path)


def test_a_link_to_coordinator_state_in_another_letter_case_is_neither_read_nor_written(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """On a case-insensitive disk ``.COHERENCE`` is the coordinator's own
    directory; read and write through a link spelled that way answer
    ``invalid_path`` and touch nothing there, on any disk."""
    _seed(tmp_path)
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        secret = tmp_path / ".coherence" / "hook.secret"
        before = secret.read_bytes()
        (tmp_path / "data" / "upper.md").symlink_to("../.COHERENCE/hook.secret")

        read = _do_read(vol, config, "data/upper.md")
        wrote = _do_write(vol, config, "data/upper.md", "overwritten")

        assert (read.structuredContent["reason"], wrote.structuredContent["reason"]) == ("invalid_path", "invalid_path")
        assert "content" not in read.structuredContent
        assert before.decode().strip() not in str(read.structuredContent)
        assert secret.read_bytes() == before
    finally:
        stop_coordinator(tmp_path)


def test_read_missing_file_is_not_stale_view(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, content=b"v1")  # creates data/ but not nope.txt
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        result = _do_read(vol, config, "data/nope.txt")
        assert result.isError is True
        assert result.structuredContent["reason"] == "file_not_found"
        assert result.structuredContent["reason"] != "stale_view"
    finally:
        stop_coordinator(tmp_path)


def test_read_empty_file_is_valid_view(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, rel="data/empty.txt", content=b"")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        result = _do_read(vol, config, "data/empty.txt")
        assert result.isError is False
        assert result.structuredContent["content"] == ""
    finally:
        stop_coordinator(tmp_path)


def test_read_binary_file_unsupported(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, rel="data/bin.dat", content=b"\xff\xfe\x00\x01")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        result = _do_read(vol, config, "data/bin.dat")
        assert result.isError is True
        assert result.structuredContent["reason"] == "binary_unsupported"
    finally:
        stop_coordinator(tmp_path)


# --- honesty surface (SC4) ---------------------------------------------------


def test_tool_descriptions_state_the_scope() -> None:
    for desc in (_READ_DESC, _WRITE_DESC, _STATUS_DESC, *_registered_descriptions().values()):
        assert "SINGLE-HOST" in desc
        assert "auto-merge" in desc
    assert "heterogeneous_scope_detectable=false" in _STATUS_DESC


def test_the_effect_descriptions_never_send_a_lost_record_or_a_lost_answer_to_a_second_firing() -> None:
    """The model reads the descriptions before any deny: the settle
    description's ``effect_not_found`` clause says a lost record may hide a
    fired effect, and the begin description's lost-answer clause sends the
    agent to the retried begin's own next step."""
    descriptions = _registered_descriptions()
    settle, begin = descriptions["swg_effect_settle"], descriptions["swg_effect_begin"]

    assert "the effect may have fired, so do not fire it again or begin it under any key" in settle
    assert "follow that answer's own next step (recover=begin_again)" in begin
    assert (
        "so do not fire: follow its next_step over the begin's own, since a begin of the key that is then "
        "admitted means its record was lost (recover=begin_again)"
    ) in settle


def test_the_effect_text_never_fires_twice_after_a_lost_settle() -> None:
    """A begin sent after a lost settle may be admitted again. The
    instructions fire only on a begin the agent has not fired yet and never
    begin under a new key to get past a refusal, and the begin description
    names the lost settle. The settle description's lost-record glosses are
    pinned above."""
    instructions = _flat(INSTRUCTIONS)
    begin = _flat(_registered_descriptions()["swg_effect_begin"])

    assert "you have not fired it yet" in instructions
    assert "Never begin under a new key to get past a refusal unless its next_step says so" in instructions
    assert "unless you already fired it (a begin sent after a lost settle)" in begin


def test_the_effect_text_settles_rejected_only_when_the_effect_cannot_still_happen() -> None:
    """Every caller of one server shares its owner, so a key this server
    began may be another caller's, still firing. The instructions and the
    settle description each say that a key is settled rejected only when its
    effect cannot still happen, and the instructions say to report a key the
    agent cannot account for. The begin description's ``reconcile`` clause
    is pinned with that tool."""
    instructions = _flat(INSTRUCTIONS)
    effect_record = instructions[instructions.index("EFFECT RECORD:") : instructions.index("WRITE HOLDS")]
    assert "Every caller of this server shares one owner for its effect keys" in effect_record
    assert "a timeout or missing answer is not proof" in effect_record
    assert "report the key instead of settling it" in effect_record
    settle = _registered_descriptions()["swg_effect_settle"]
    assert "rejected only if it did not happen and cannot still happen" in settle
    assert "another caller of this server, or another attempt of this session" in settle
    assert "rejected if it did not," not in settle


#: FROZEN duplicates of what the registered ``swg_status`` description must
#: name (never imported from the code under test): the session's
#: ``principal_claim`` with its five values, and the two coordinator counters.
_PRINCIPAL_CLAIM_VALUES = ("bound", "unsupported", "unconfirmed", "refused", "not_attempted")
_PRINCIPAL_COUNTERS = ("caller_principal_absent_total", "caller_principal_refused_total")


def test_the_registered_status_description_names_the_principal_claim_and_counters() -> None:
    """The description the model reads for ``swg_status`` — the registered
    tool's, as a client lists it — names ``principal_claim``, each of its
    five values, what ``refused`` means for every later tool call, and the
    two caller-principal counters as ``null`` when unreported. A model that
    only sees the description cannot otherwise tell a session that lost
    coordination from a coordinator that is off."""
    import asyncio

    from ccs.mcp.server import build_server

    tools = {tool.name: tool for tool in asyncio.run(build_server().list_tools())}
    description = tools["swg_status"].description or ""

    assert "principal_claim" in description
    for value in _PRINCIPAL_CLAIM_VALUES:
        assert value in description, value
    assert "refused" in description and "restart_session" in description
    assert "swg_read, swg_gate and swg_reacquire get that deny too when this session holds a principal" in description
    assert "every later call that writes, gives back a hold, begins or settles is refused" in description
    assert "(a refuse-mode swg_write can answer internal_error instead)" in description
    for counter in _PRINCIPAL_COUNTERS:
        assert counter in description, counter
    assert "null" in description


#: FROZEN duplicate of the store-format field ``swg_status`` forwards (#294).
_SCHEMA_FIELD = "registry_schema_version"


def test_the_registered_status_description_names_the_registry_schema_version() -> None:
    """The registered ``swg_status`` description names
    ``registry_schema_version`` and, in the same clause, says it is ``null``
    when the coordinator does not report one. Prevents a model reading a null
    schema as a store with no version, or never learning the field exists."""
    description = _registered_descriptions()["swg_status"]

    assert _SCHEMA_FIELD in description
    clause = description.split(_SCHEMA_FIELD, 1)[1].split(")", 1)[0]
    assert "null" in clause, clause


#: FROZEN duplicate of the field ``swg_status`` reports the commit-landing
#: refusal's presence in.
_GUARD_FIELD = "guards_commit_landing"


def test_the_registered_status_description_names_guards_commit_landing_and_what_null_means() -> None:
    """The registered ``swg_status`` description names
    ``guards_commit_landing`` and, in the same clause, its three values: true
    when a swg_write is refused ``commit_landing``, false when the coordinator
    lets it through, and null as cannot tell. Prevents a model reading null
    as false, or never learning that its coordinator lets such a write land
    under a peer's commit."""
    description = _registered_descriptions()["swg_status"]

    assert _GUARD_FIELD in description
    clause = description.split(_GUARD_FIELD, 1)[1].split(")", 1)[0]
    for word in ("true", "false", "null", "commit_landing", "cannot tell"):
        assert word in clause, (word, clause)


#: FROZEN duplicate of the four handoff tools' registered names (#185).
_HANDOFF_TOOLS = ("swg_transfer", "swg_accept", "swg_decline", "swg_withdraw")


def _registered_descriptions() -> dict[str, str]:
    """Each tool's description as a client lists it from the built server."""
    import asyncio

    from ccs.mcp.server import build_server

    return {
        tool.name: tool.description or ""
        for tool in asyncio.run(build_server().list_tools())
    }


def test_every_handoff_tool_and_the_instructions_say_a_transfer_fences_the_giver_and_reserves_nothing() -> None:
    """A model that reads only one handoff tool's description, or only the
    server instructions, must learn both halves: a transfer fences the giver
    (its own later writes are refused) and does not reserve the path (other
    sessions keep writing it). Read as a reservation, a successor would wait
    on a path a bystander can still overwrite."""
    descriptions = _registered_descriptions()

    for name in _HANDOFF_TOOLS:
        text = descriptions[name].lower()
        assert "fences the giver" in text, name
        assert "does not reserve the path" in text, name
        assert "single-host" in text, name
    instructions = INSTRUCTIONS.lower()
    assert "fences the giver" in instructions
    assert "does not reserve the path" in instructions
    assert "handed_off" in instructions and "stop_and_report" in instructions


def test_the_transfer_tool_and_the_instructions_say_the_fence_covers_this_session_only() -> None:
    """The fence is on this MCP session's writes. The same model writing the
    path through its own file tools or a shell is another session, and nothing
    refuses it, so the giver must learn before its first refused write, not
    after, that it may write a handed-off path by no route at all."""
    transfer = _flat(_registered_descriptions()["swg_transfer"]).lower()
    instructions = _flat(INSTRUCTIONS).lower()

    for text in (transfer, instructions):
        assert "the fence covers this mcp session only" in text
        assert "is not refused" in text


def test_the_accept_tool_says_an_overtaken_handoff_answers_overtaken() -> None:
    """An accept of a handoff a bystander overtook is taken but changes
    nothing and answers ``status=overtaken`` with the bystander as
    ``counterparty``: not an error, so a successor reading only the
    description must learn that an accept is not always a completion."""
    text = _registered_descriptions()["swg_accept"]

    assert "status=overtaken" in text
    assert "counterparty" in text
    assert "nothing has written it since" in text  # only an acquire leaves it live
    assert "refused handoff_not_live" in text


def test_the_transfer_tool_says_how_a_giver_tells_its_transfer_landed() -> None:
    """A giver unsure whether an earlier transfer landed (its context was
    compacted, or the session restarted) may hold no result's next step, only
    the tool's description, so the description carries the same rule: a
    handoff at the version it held means the transfer landed, and transferring
    again or withdrawing to start over hands the path on a second time."""
    text = _registered_descriptions()["swg_transfer"]

    assert "version_at_transfer" in text
    assert "means your transfer landed" in text
    assert "do not transfer again, and do not withdraw to start over" in text


def test_the_transfer_tool_names_the_successor_by_the_id_its_own_status_tool_reports() -> None:
    """The giver names the successor by the value the successor's
    OWN status tool reports, and the status tool says that value names the
    session as a successor only while its principal claim is bound (the
    coordinator knows a session-level id through its principal binding)."""
    descriptions = _registered_descriptions()

    assert "session_agent_id" in descriptions["swg_transfer"]
    assert "swg_status" in descriptions["swg_transfer"]
    assert "session_agent_id" in descriptions["swg_status"]
    assert "only while principal_claim is bound" in descriptions["swg_status"]


def test_the_withdraw_tool_is_taken_only_on_instruction_and_is_never_the_givers_recovery() -> None:
    """The giver's withdraw lifts its own fence, so it is one call away from
    a fenced giver. Its description says it is taken only on the user's or
    host's explicit instruction and is never the recovery for the
    ``handed_off`` refusal, beside the non-reservation statement; and, the
    negative pin, it names no way back to writing: no recover verb, no
    retry, no write tool to call after it."""
    text = _registered_descriptions()["swg_withdraw"]

    assert "only on the user's or host's explicit instruction" in text
    assert "never the recovery for the handed_off refusal" in text
    assert "does not reserve the path" in text
    assert "recover=" not in text
    assert "retry" not in text.lower()
    assert "swg_write" not in text


def test_the_read_and_cas_descriptions_name_the_handoff_key() -> None:
    """The read result carries the path's handoff record and a CAS win
    what it did to a live handoff; the descriptions say so, so a model knows
    the key it may find."""
    descriptions = _registered_descriptions()

    assert "handoff" in descriptions["swg_read"]
    assert "handoff" in descriptions["swg_write_cas"]


def test_instructions_state_forbidden_and_trust_boundary() -> None:
    text = _flat(INSTRUCTIONS).lower()
    assert "different hosts" in text
    assert "auto-merge" in text
    assert "trust boundary" in text
    assert "single-uid" in text


# --- what the server tells an agent up front matches what it answers ----------

#: FROZEN: the tools a client lists, thirteen, ``swg_release`` and the two
#: effect tools among them. Both effect tools are listed whether or not the
#: coordinator names a reconciler.
_TOOL_NAMES = (
    "swg_read", "swg_write", "swg_reacquire", "swg_release", "swg_status", "swg_gate",
    "swg_write_cas", "swg_transfer", "swg_accept", "swg_decline", "swg_withdraw",
    "swg_effect_begin", "swg_effect_settle",
)
#: FROZEN: the refusal types the shared table answers that a swg_write never
#: meets: a compare-and-set's own four, a start's refusal of ``.coherence``
#: (no tool call carries it), and a second thread on the volume, which the
#: server's lock rules out.
_NOT_FROM_A_WRITE = (
    CasVersionConflict, CasRetriesExhausted, CasUnissuable, ViewWedged, CoherenceDirRefused, InternalConcurrencyError,
)
#: The tools whose refusals map through the shared table alone.
_SHARED_TABLE_TOOLS = ("swg_reacquire",)
#: Constructor arguments for the refusal types that take more than a message.
_REFUSAL_ARGS: dict[type, tuple[object, ...]] = {
    CommitLanding: ("data/x.md", 3, 42),
    EffectInputInvalid: ("key", "detail"),
    GiverFenced: ("data/x.md", "6b0f3c1e-4a5d-5b7e-9c2f-1d3e5a7b9c0d", 3),
    OtherHolder: ("data/x.md", "5d0f3c9a8b7e4d21a6c3b2e1f0d9c8b7"),
    LinkOutOfManaged: ("data/l/x.md", "data/l", "other/x.md"),
    CasRetriesExhausted: ("data/x.md", 8, 3),
    CasUnissuable: ("data/x.md", "epoch_token"),
    CoherenceDirRefused: ("coherence_link", "/ws/.coherence", "detail"),
    RedirectRefused: ("http://elsewhere/", 307),
    WorkspacePathRefused: (WORKSPACE_LINK_KIND,),
}


def _names(text: str, token: str) -> bool:
    """Whether ``text`` names ``token`` as a whole word: ``swg_reacquire`` does
    not name ``reacquire``, nor ``stop_and_report`` ``stop``."""
    return re.search(rf"(?<!\w){re.escape(token)}(?!\w)", text) is not None


def _flat(text: str) -> str:
    """``text`` with each run of whitespace one space, so a phrase is found
    across the instructions' line breaks."""
    return " ".join(text.split())


def _span(text: str, phrase: str) -> tuple[int, int]:
    """Where ``phrase`` sits in ``text``, any run of whitespace between its
    words, as raw offsets. It must match in one place only: a missing phrase
    fails here instead of reading as offset -1."""
    found = [match.span() for match in re.finditer(r"\s+".join(map(re.escape, phrase.split())), text)]
    assert len(found) == 1, (phrase, found)
    return found[0]


def _code_units(text: str) -> int:
    """``text``'s length in UTF-16 code units, never fewer than ``len``: a
    host that counts either way cuts no later than this."""
    return len(text.encode("utf-16-le")) // 2


#: Claude Code's documented cut for server instructions and for the
#: description of a tool that loads upfront, and the cut before 2.1.296.
_HOST_CUT = 4096
_OLDER_HOST_CUT = 2048


def _instances(kind: type) -> list[BaseException]:
    """A refusal of ``kind``, and one more per flag the class declares, set
    the other way: a mapper may answer a flagged refusal with its own row."""
    args = _REFUSAL_ARGS.get(kind, ("detail",))
    flags = {name: not value for name, value in vars(kind).items() if isinstance(value, bool)}
    return [kind(*args), *(kind(*args, **{name: value}) for name, value in flags.items())]


def _refusals(kinds: Iterable[type]) -> list[BaseException]:
    """Every refusal of ``kinds``, each compare-and-set refusal by the reason
    it carries, as each write refused over its epoch, each caller-principal
    refusal settled or not, and a plain
    ``CoherenceError``, which no row recognises."""
    found = [exc for kind in kinds for exc in _instances(kind)]
    found += [CasVersionConflict("data/x.md", 1, 2, reason=reason) for reason in deny._CAS_TERMINALS]
    found += [CommitEpochRefused(reason) for reason in deny._WRITE_EPOCH_TERMINALS]
    found += [
        CallerPrincipalRefused(reason, "detail", settled=settled)
        for reason in sorted(CALLER_PRINCIPAL_REASONS)
        for settled in (True, False)
    ]
    return [*found, CoherenceError("detail")]


def _handoff_answers(every: list[BaseException]) -> dict[str, list[CallToolResult]]:
    """The four handoff tools' refusals: their mapper over ``every``, and the
    typed refusals each returns as a value."""
    refused_grants = [
        handoff_transfer_refusal_result([{"path": "data/x.md", "transferred": False, "reason": reason}], "d")
        for reason in sorted(HANDOFF_TRANSFER_REFUSAL_REASONS)
    ]
    answers = {"swg_transfer": [*(handoff_deny_result(exc, "transfer") for exc in every), *refused_grants]}
    for verb in sorted(deny.HANDOFF_UNCONFIRMED_NEXT_STEPS.keys() - {"transfer"}):
        refused = [handoff_verb_refusal_result(reason, "d", {}) for reason in sorted(deny.HANDOFF_REFUSALS)]
        answers[f"swg_{verb}"] = [*(handoff_deny_result(exc, verb) for exc in every), *refused]
    return answers


_EFFECT_VALUE_REASONS = {"begin": EFFECT_BEGIN_REFUSAL_REASONS, "settle": EFFECT_SETTLE_REFUSAL_REASONS}


def _effect_answers(every: list[BaseException]) -> dict[str, list[CallToolResult]]:
    """The two effect tools' refusals: their mapper over ``every`` and their
    own two raises, and each reason that tool returns as a value."""
    own = [*_instances(EffectInputInvalid), *_instances(EffectRecordUnsupported)]
    answers = {
        f"swg_effect_{verb}": [
            *(effect_deny_result(exc, verb) for exc in [*every, *own]),
            *(effect_refusal_result(reason, "d", {}) for reason in sorted(reasons)),
        ]
        for verb, reasons in _EFFECT_VALUE_REASONS.items()
    }
    answers["swg_effect_begin"].append(effect_unmanaged_input_result("d"))
    return answers


def _hold_on_unrecorded_content() -> StaleView:
    """The one hold swg_gate answers with a row of its own."""
    held = StaleView("detail")
    held.hold_cause = HOLD_CONTENT_CLAIM_ABSENT
    return held


def _answers() -> dict[str, list[dict]]:
    """Each tool's possible refusals, from the mapper its code calls, over
    every refusal type the deny tables answer (more than each tool's volume
    call raises), plus the unattached refusal every tool can give. Taken from
    the tables, so a new row is checked without a change here."""
    kinds = dict.fromkeys([*deny._TERMINALS, *deny._WRITE_TERMINALS, *deny._RELEASE_UNCONFIRMED_TYPES])
    every = _refusals(kinds)
    writes = [exc for exc in every if type(exc) not in _NOT_FROM_A_WRITE]
    results = {
        "swg_read": [read_deny_result(exc) for exc in every],
        "swg_write": [write_deny_result(exc, mode) for exc in writes for mode in get_args(OnHeld)],
        "swg_gate": [gate_deny_result(exc) for exc in [*every, _hold_on_unrecorded_content()]],
        "swg_release": [release_deny_result(exc) for exc in every],
        **{tool: [deny_result(exc) for exc in every] for tool in _SHARED_TABLE_TOOLS},
        "swg_write_cas": [deny.write_cas_deny_result(exc) for exc in every],
        **_handoff_answers(every),
        **_effect_answers(every),
    }
    results["swg_write_cas"].append(cas_exhausted_result("detail"))
    unattached = {
        f"swg_effect_{verb}": effect_unavailable_result("detail", verb) for verb in _EFFECT_VALUE_REASONS
    }
    shared = coordinator_unavailable_result("detail")
    return {tool: [r.structuredContent for r in [*found, unattached.get(tool, shared)]] for tool, found in results.items()}


def _client_error_calls(scope: ast.AST) -> set[tuple[str, str]]:
    """Each ``(reason, recover)`` of a ``_client_error_result`` call in ``scope``."""
    return {
        (call.args[0].value, call.args[1].value)
        for call in ast.walk(scope)
        if isinstance(call, ast.Call) and getattr(call.func, "id", None) == "_client_error_result"
    }


def _client_errors(function: str | None = None) -> set[tuple[str, str]]:
    """Each ``(reason, recover)`` the server's code answers an input or disk
    error with, read from its ``_client_error_result`` calls: in ``function``
    when one is named, else anywhere in the module."""
    tree = ast.parse(inspect.getsource(server_module))
    scopes = [node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == function]
    return {pair for scope in (scopes if function else [tree]) for pair in _client_error_calls(scope)}


def _functions_with_client_errors() -> set[str]:
    """The name of every function in the server module that answers an input
    or disk error itself."""
    tree = ast.parse(inspect.getsource(server_module))
    return {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and _client_error_calls(node)}


#: FROZEN: the tools each input-error function answers for.
_INPUT_ERROR_TOOLS = {
    "_do_read": ("swg_read",),
    "_do_gate": ("swg_gate",),
    "_do_write": ("swg_write",),
    "_do_reacquire": ("swg_reacquire",),
    "_do_release": ("swg_release",),
    "_do_write_cas": ("swg_write_cas",),
    "_do_transfer": ("swg_transfer",),
    "_do_handoff_verb": ("swg_accept", "swg_decline", "swg_withdraw"),
    "_do_effect_begin": ("swg_effect_begin",),
}


def test_the_write_description_names_every_reason_swg_write_can_answer() -> None:
    """Every ``reason`` ``_do_write`` can return -- each swg_write row, each
    shared row a write reaches, the unattached refusal and its input and disk
    errors, all taken from the code -- is named in the registered swg_write
    description, as is ``opted_in``, the key a refuse-mode server's success
    adds. Prevents an agent meeting a refusal (``other_holder``, say) of which
    the tool it called says nothing."""
    reasons = {answer["reason"] for answer in _answers()["swg_write"]}
    reasons |= {reason for reason, _ in _client_errors("_do_write")}
    description = _registered_descriptions()["swg_write"]

    assert {"other_holder", "link_out_of_managed", "invalid_path", "commit_landing"} <= reasons  # reached them
    assert [reason for reason in sorted(reasons) if not _names(description, reason)] == []
    assert _names(description, "opted_in")


def test_the_write_description_says_where_commit_landing_is_answered() -> None:
    """``commit_landing`` is answered in both modes, and only by this
    package's coordinator; its clause names the recovery verb and its steps.
    Prevents a displace-mode agent believing only refuse mode meets it, and
    an agent on the Claude Code plugin's coordinator, which lets the write
    through to be overwritten, reading the refusal's absence as safety."""
    description = _flat(_registered_descriptions()["swg_write"])

    clause = description.split("commit_landing", 1)[1].split(";", 1)[0]

    for words in ("in both modes", "on this package's coordinator only", "nothing was written",
                  "recover=read_then_merge", "swg_read", "swg_write_cas"):
        assert words in clause, (words, clause)


#: FROZEN: rules each registered description must carry before an older
#: host's cut, so a model on Claude Code before 2.1.296 still receives them.
_EARLY_RULES = (
    ("swg_read", "KEEP BOTH version and owner_generation and pass them to swg_gate"),
    ("swg_read", "it can be overwritten by that commit when it lands"),
    (
        "swg_read",
        "While it shows the file, in any spelling that opens it or under the path a link leads to, held_by "
        "another_agent, or held is null, do not write the file, which would take it from an edit that may be open",
    ),
    ("swg_write", "recover with swg_reacquire, then write FROM its bytes, never the content you just sent"),
    ("swg_write", "build from what that returns, never from an older read"),
    ("swg_write", "until that commit lands swg_read answers stale_view"),
    ("swg_write", "commit_preempted, a mid-write preempt"),
    ("swg_gate", "do NOT take the action"),
    ("swg_gate", "cannot confirm the grant: do not take the action"),
    ("swg_gate", "re-decide from those bytes, and gate each file with both comparands its read returned"),
    (
        "swg_gate",
        "On any refusal of this tool: if you began an effect key for this action, its begin answered durable=true and "
        "you have not fired it, then, unless another caller of this server may hold it, settle it rejected when you "
        "stop, decide not to act, or would now send another payload. Never fire under it once settled: to act after "
        "all, begin its next retry key once that settle answers state=rejected.",
    ),
    ("swg_effect_begin", "never you or the attempt. Every retry starts from this key"),
    ("swg_effect_begin", "pass it on with the step, or ask for it"),
    ("swg_effect_begin", "Every caller of this server shares one owner for its effect keys"),
    (
        "swg_effect_begin",
        "fire the effect once, unless you already fired it (a begin sent after a lost settle) or settled this key "
        "after durable=true",
    ),
    (
        "swg_effect_begin",
        "But report the keys and do not fire a retry key (/2, /3) unless you know the key before it was settled "
        "rejected, nor an effect you fired before or began with durable=false (for this date or release if it "
        "recurs), unless you know it did not and cannot still happen.",
    ),
    ("swg_effect_begin", "so do not fire: look for the effect at its target"),
    ("swg_effect_begin", "send it again unchanged, once; if that gets none too, report the key"),
    ("swg_effect_begin", "Never fire on an error"),
    ("swg_effect_begin", "another caller of this server may hold the key, report the key and do not settle it"),
    ("swg_effect_begin", "or it may still happen (another attempt of this session may be firing it)"),
    ("swg_effect_begin", "do not settle it; otherwise settle it, rejected only if it did not happen"),
    ("swg_effect_settle", "rejected only if it did not happen and cannot still happen"),
    ("swg_effect_settle", "do not settle it; report the key, and do not fire the effect under it or any other"),
    (
        "swg_effect_settle",
        "Never fire under a key you settled after durable=true: to act after all, begin its next retry key once a "
        "settle of it answered state=rejected (after durable=false, the first key, once the store is fixed).",
    ),
    ("swg_effect_settle", "send it again unchanged, once; if none again, do not fire: report the key"),
    ("swg_effect_settle", "if it is not the outcome you sent, report the key (recover=check_state)"),
    ("swg_transfer", "write a path you handed off by no route"),
    ("swg_transfer", "do not transfer again"),
    ("swg_status", "null means cannot tell, never that nothing is held"),
)


def test_every_registered_description_fits_the_host_cut() -> None:
    """Claude Code cuts the description of a tool that loads upfront at
    4,096 characters, and the model sees only the text before the cut.
    Prevents a tool whose later rules, the ones a refusal points back to,
    never reach the model."""
    descriptions = _registered_descriptions()

    assert sorted(descriptions) == sorted(_TOOL_NAMES)
    too_long = {name: _code_units(text) for name, text in descriptions.items() if _code_units(text) > _HOST_CUT}
    assert too_long == {}


@pytest.mark.parametrize(("tool", "rule"), _EARLY_RULES)
def test_each_description_states_its_load_bearing_rules_before_an_older_hosts_cut(tool: str, rule: str) -> None:
    """Claude Code before 2.1.296 cuts at 2,048 characters. Each rule here
    keeps an agent from a lost update or a second firing, so it sits wholly
    before that cut in the registered description."""
    start, end = _span(_registered_descriptions()[tool], rule)

    assert end <= _OLDER_HOST_CUT, (tool, rule, start, end)


def test_the_write_description_says_to_wait_through_stale_view_after_commit_landing() -> None:
    """The commit_landing clause of swg_write carries the wait: swg_read
    answers stale_view until the other session's commit lands, so read again
    for up to about a minute. Prevents an agent taking that read's refusal for
    a reason to stop."""
    description = _flat(_registered_descriptions()["swg_write"])

    clause = description.split("commit_landing", 1)[1].split(";", 1)[0]

    for words in ("stale_view", "wait about a second", "swg_read again", "for up to about a minute"):
        assert words in clause, (words, clause)


def test_the_begin_description_says_what_to_do_with_an_outcome_unknown_key() -> None:
    """effect_outcome_unknown: an earlier begin may have fired. The begin
    description says to find out, to report the key and not settle it when the
    agent cannot tell, the effect may still happen or another caller may hold
    the key, and only otherwise to settle. Each reason to report comes before
    the settle: one left behind it sent an agent whose effect may still happen
    to a settle with no true outcome. Prevents a reconcile read as "settle it
    rejected and fire again"."""
    begin = _flat(_registered_descriptions()["swg_effect_begin"])
    start, end = "effect_outcome_unknown", "(recover=reconcile)"
    assert start in begin and end in begin

    clause = begin[begin.index(start) : begin.index(end)]

    assert (
        "if you cannot tell, or it may still happen (another attempt of this session may be firing it), "
        "or another caller of this server may hold the key, report the key and do not settle it; "
        "otherwise settle it, rejected only if it did not happen"
    ) in clause


#: FROZEN: how to name an effect's key, whole, and its retry's.
_KEY_NAMING_RULE = (
    "The key names this one effect (billing/invoice-0042/charge), with the date or release it is "
    "for if it recurs, never you or the attempt."
)
_RETRY_START_RULE = "Every retry starts from this key: pass it on with the step, or ask for it."
_RETRY_KEY_CLAUSE = (
    "effect_key_rejected, it did not happen and the key is spent (recover=new_key): only once the "
    "effect's latest key is settled rejected does a retry take a new one, the first key plus /2, then /3 "
    "in its place, and a firing you found did not happen and cannot still happen no longer counts as "
    "fired;"
)
_KEY_TOO_LONG_CLAUSE = (
    "effect_input_invalid, an input is outside its bounds: fix it, but when input=key and that key "
    "is a retry key or one you were given, do not change it, whatever the next_step says: report "
    "it (recover=fix_input)."
)


def test_the_effect_texts_name_a_key_after_its_effect_and_never_let_the_agent_choose_one() -> None:
    """A key is refused a second firing only when every agent given the step
    reaches the same key. The begin description says what the key names, that
    a retry starts from that key, handed on or asked for since a second agent
    may name the effect in other words, how its retry is spelled, and that a
    retry takes the next spelling only once the latest key is settled
    ``rejected``: the coordinator admits any of them while an earlier one is
    still unknown. A key over the bound is reported, not shortened: two agents
    would shorten it to two keys. Neither the description nor the instructions
    calls the key the agent's choice."""
    begin = _flat(_registered_descriptions()["swg_effect_begin"])

    assert {_KEY_NAMING_RULE, _RETRY_START_RULE} <= set(_sentences(begin))
    assert _RETRY_KEY_CLAUSE in begin
    assert _KEY_TOO_LONG_CLAUSE in begin
    assert "swg_effect_begin records it under a key naming it." in _flat(INSTRUCTIONS)
    assert "you choose" not in begin and "you choose" not in _flat(INSTRUCTIONS)


def test_the_begin_description_fires_only_on_a_durable_record_never_twice() -> None:
    """An admitted begin fires once when its record is durable and the agent
    has not fired it yet; a begin sent after a lost settle may be admitted
    too. A record that is not durable may have lost an earlier attempt in a
    restart, so the agent looks for the effect at its target instead of
    firing. Prevents a second firing of an effect the record no longer
    shows."""
    begin = _flat(_registered_descriptions()["swg_effect_begin"])
    assert "durable=false means" in begin

    assert "When durable=true, fire the effect once, unless you already fired it" in begin
    assert "(a begin sent after a lost settle)" in begin
    durable_false = begin[begin.index("durable=false means") :].split(". ", 1)[0]
    for words in ("so do not fire: look for the effect at its target", "whatever key it went under",
                  "settle confirmed if it is there", "rejected only if it did not happen and cannot still happen",
                  "report the key if you cannot tell"):
        assert words in durable_false, (words, durable_false)


#: FROZEN: the fire rule, whole. A substring pin passes when a clause is added
#: inside the sentence ("..., then settle it rejected"), which reverses it.
_BEGIN_FIRES_WHEN_DURABLE = (
    "When durable=true, fire the effect once, unless you already fired it (a begin "
    "sent after a lost settle) or settled this key after durable=true, then settle it with "
    "swg_effect_settle."
)
_BEGIN_DOES_NOT_FIRE_WHEN_NOT_DURABLE = (
    "durable=false means the record does not survive a coordinator restart, and a "
    "restart may have lost an earlier attempt under this key, so do not fire: look "
    "for the effect at its target, whatever key it went under, then settle confirmed "
    "if it is there, rejected only if it did not happen and cannot still happen, and "
    "report the key if you cannot tell."
)
_INSTRUCTIONS_FIRE_RULE = (
    "Fire it only when a begin succeeds with state=unknown and durable=true and you "
    "have not fired it yet or since settled it; then settle it with swg_effect_settle.",
    "On durable=false, look for the effect at its target before you settle.",
)


def _sentences(text: str) -> list[str]:
    return re.split(r"(?<=\.)\s+", _flat(text))


def test_the_fire_rule_sentences_are_whole() -> None:
    """The begin description's two durable sentences and the instructions'
    fire rule each appear as a whole sentence, word for word. Prevents a
    clause added inside one of them, such as "settle it rejected" after
    "report the key if you cannot tell", from changing when an effect fires
    or is settled rejected while every substring pin still passes."""
    begin = _sentences(_registered_descriptions()["swg_effect_begin"])
    instructions = _sentences(build_server().instructions or "")

    assert _BEGIN_FIRES_WHEN_DURABLE in begin
    assert _BEGIN_DOES_NOT_FIRE_WHEN_NOT_DURABLE in begin
    for sentence in _INSTRUCTIONS_FIRE_RULE:
        assert sentence in instructions, sentence


#: FROZEN: what to do when a call gets no answer, and which refusal may have
#: recorded something, up to the first refusal each description then lists.
_NO_ANSWER_AND_REFUSALS = {
    "swg_effect_begin": (
        "If a begin times out or gets no answer, do not fire and do not change the key: send it again "
        "unchanged, once; if that gets none too, report the key. Never fire on an error. Only "
        "commit_unconfirmed may have recorded the key; follow a refusal's next_step or, with none, its "
        "recover verb: effect_outcome_unknown, "
    ),
    "swg_effect_settle": (
        "Answers {key, state}. If a settle times out or gets no answer, send it again unchanged, once; if "
        "none again, do not fire: report the key. Only commit_unconfirmed may have recorded the outcome; follow "
        "a refusal's next_step or, with none, its recover verb: effect_not_found, "
    ),
}


@pytest.mark.parametrize("tool", sorted(_NO_ANSWER_AND_REFUSALS))
def test_the_effect_descriptions_say_what_a_missing_answer_and_a_refusal_leave_behind(tool: str) -> None:
    """A host that times a call out gives the agent no next_step, so the
    description carries the rule: the same call again, once, then a report.
    It must not say that no refusal records anything, since the write behind
    ``commit_unconfirmed`` may have landed, nor that every refusal carries a
    next_step, since the framework's own refusal of a missing argument
    carries none."""
    description = _flat(_registered_descriptions()[tool])

    assert _NO_ANSWER_AND_REFUSALS[tool] in description
    for claim in ("nothing was recorded", "refusal changes nothing", "Every refusal is an error result"):
        assert claim not in description, claim


def test_the_effect_descriptions_say_every_caller_of_the_server_shares_one_owner() -> None:
    """Begin and settle each say that every caller of this server shares one
    owner, and settle says why and what to do: the coordinator sees one agent
    per server process, so when another caller may hold the key, or the agent
    cannot tell, it reports the key instead of settling. That sits right
    before "Only the session that began the key settles it", which alone
    reads as "only this conversation"."""
    descriptions = _registered_descriptions()
    owner = "Every caller of this server shares one owner for its effect keys"
    for tool in ("swg_effect_begin", "swg_effect_settle"):
        assert owner in _flat(descriptions[tool]), tool
    settle = _flat(descriptions["swg_effect_settle"])
    only = "Only the session that began the key settles it"
    assert only in settle

    before = settle[: settle.index(only)].rstrip().rsplit(". ", 1)[-1]

    assert before.startswith(owner), before
    assert "since every caller of one server process is one agent to the coordinator" in before
    assert before.endswith(
        "or you cannot tell, do not settle it; report the key, and do not fire the effect under it or any other."
    ), before


#: FROZEN: how to recover a null expected_generation, whole. The refusal's own
#: detail states the same three branches (tests/mcp/test_gate_tool.py).
_GATE_NULL_GENERATION_RECOVERY = (
    "expected_generation=null is refused with reason=missing_comparand, recover=reread: if the "
    "swg_read you decided from returned a number as owner_generation, call swg_gate again with "
    "both. If it returned owner_generation=null, or you no longer have its values, swg_reacquire, "
    "then swg_read every file you decided from (a reacquire of one ends the grant on the others), "
    "re-decide from those bytes, and gate each file with both comparands its read returned. If "
    "owner_generation is still null after at most two more tries from the swg_reacquire, the "
    "coordinator cannot confirm the grant: do not take the action; report it. Call this "
    "immediately BEFORE any irreversible external action"
)


def test_the_gate_description_says_how_to_recover_a_missing_comparand() -> None:
    """A gate call whose expected_generation is null is an input error, which
    carries no next_step, so the description and the refusal's detail are where
    the agent learns the recovery. Reading again does not clear a view a peer's
    commit made invalid while reacquiring does, so the description says to
    reacquire before it says to stop, and it ties the pair to the read the
    agent decided from. Without that the agent stops and reports a coordinator
    that is working, or passes a newer read's pair for an older decision."""
    descriptions = _registered_descriptions()
    gate = _flat(descriptions["swg_gate"])

    assert _GATE_NULL_GENERATION_RECOVERY in gate
    assert "does not report generations" not in _flat(descriptions["swg_read"])
    assert (
        "owner_generation=null means the coordinator did not confirm the grant for "
        "this read; swg_gate and swg_effect_begin refuse it and say how to recover"
    ) in _flat(descriptions["swg_read"])
    # Bytes that are not the version's content are not always refused, and only
    # a refusal clears by waiting: a null after a peer's commit needs a reacquire.
    assert (
        "If the bytes on disk are not the current version's content, the read is DENIED (reason=stale_view, no "
        "version) or has owner_generation=null. A denial while a peer's commit reaches disk clears on its own: wait "
        "about a second and swg_read again, for up to about a minute, with no swg_reacquire"
    ) in _flat(descriptions["swg_read"])


def test_the_gate_description_says_what_a_file_with_no_recorded_content_needs() -> None:
    """The one hold a reacquire and a new read never clear. The description says
    so before it gives the recovery of every other hold, which would go round
    for ever here, and before an older host's cut."""
    gate = _flat(_registered_descriptions()["swg_gate"])
    clause = (
        "hold_cause=content_claim_absent means the coordinator records no content for the file: only a "
        "commit records it now, so follow the deny's next_step."
    )

    assert gate.index(clause) < gate.index("On a deny: do NOT take the action") < _OLDER_HOST_CUT
    assert gate.index(clause) < gate.index("For any other stale_view that next_step is: swg_read every file")


#: FROZEN: what each description says about the reads swg_gate relies on.
_WHAT_ENDS_A_READ = (
    ("swg_gate", "On a deny: do NOT take the action — follow its next_step. A swg_reacquire or swg_write_cas by any "
     "caller of this server makes swg_gate refuse every other file until it is read again."),
    ("swg_gate", "For any other stale_view that next_step is: swg_read every file you decided from, swg_reacquire "
     "once and read them all again only if a read returned owner_generation=null, re-decide, and gate each file "
     "again. A swg_reacquire does not clear the null of a file at version 0, which is not managed, nor of any file "
     "on a coordinator from before 0.17.0 or the Claude Code plugin's, which do not report what this tool needs."),
    ("swg_gate", "On any refusal of this tool: if you began an effect key for this action, its begin answered "
     "durable=true and you have not fired it, then, unless another caller of this server may hold it, settle it "
     "rejected when you stop, decide not to act, or would now send another payload. Never fire under it once "
     "settled: to act after all, begin its next retry key once that settle answers state=rejected."),
    ("swg_reacquire", "It also makes swg_gate refuse every other file read before it, by any caller of this server, "
     "until that file is read again."),
    ("swg_write_cas", "and swg_gate then refuses every other file read before it until that file is read again."),
    ("swg_effect_settle", "Only the session that began the key settles it, so settle before this server stops: a "
     "restarted one is another session and cannot."),
)


@pytest.mark.parametrize("tool, sentence", _WHAT_ENDS_A_READ, ids=["gate", "gate-step", "gate-key", "reacquire", "write-cas", "settle"])
def test_the_descriptions_say_what_a_call_ends_for_the_callers_of_this_server(tool: str, sentence: str) -> None:
    """An agent that recovers its inputs one at a time, or gates after a
    compare-and-swap, is refused every round without these."""
    assert _flat(_registered_descriptions()[tool]).count(sentence) == 1


def test_the_gate_requires_both_comparands_before_it_runs() -> None:
    """The gate description says both comparands are required. An omitted
    argument is refused by the tool's input schema before the gate runs, so it
    never answers recover=reread, and the description must not say it does."""
    tools = {tool.name: tool for tool in asyncio.run(build_server().list_tools())}
    required = set(tools["swg_gate"].inputSchema["required"])
    gate = _flat(tools["swg_gate"].description)

    assert {"expected_version", "expected_generation"} <= required
    assert "both are required" in gate
    assert gate.count("recover=reread") == 1, "only the expected_generation=null sentence"


def test_the_status_description_says_how_to_tell_your_own_holds() -> None:
    """Holder ids are per attempt and every caller of one server process is
    one agent to the coordinator, so an agent tells its own holds by held_by,
    never by comparing ids. Prevents an agent waiting on its own earlier
    attempt as on a stranger."""
    status = _flat(_registered_descriptions()["swg_status"])

    assert "ids are per attempt, so it never equals session_agent_id" in status
    assert "every caller of one server process is one agent to the coordinator" in status
    assert _names(status, "held_by")


#: FROZEN: the instructions' rules against a lost update or a second firing,
#: and the refusal frame, each a whole sentence. A host that cuts at 2,048
#: characters still delivers every one of them.
_FIRST_RULES = (
    "swg_write is DENIED (reason=stale_view, recover=reacquire) if the file changed since you read it, "
    "by a peer's commit or an out-of-band edit.",
    "Recover with swg_reacquire, then write FROM the bytes it returns.",
    "Right before you swg_write an existing file, swg_read (or swg_reacquire) it and build from that: a "
    "change since an older read may be erased unwarned.",
    "Right before ANY irreversible external action you decided from a swg_read, call swg_gate with the "
    "version and owner_generation that read returned.",
    "On a deny do not take the action: re-read every input, then re-decide.",
    "Fire it only when a begin succeeds with state=unknown and durable=true and you have not fired it yet or "
    "since settled it; then settle it with swg_effect_settle.",
    "On durable=false, look for the effect at its target before you settle.",
    "Every caller of this server shares one owner for its effect keys: this server's session.",
    "Settle rejected only when the action did not happen and cannot still happen: a timeout or missing "
    "answer is not proof, and another caller of this server, or a call already sent, may still make it happen.",
    "When another caller of this server may hold the key, or you cannot tell, report the key instead of "
    "settling it.",
    "Never begin under a new key to get past a refusal unless its next_step says so.",
    "REFUSALS carry reason, recover, retryable and detail; a next_step, when there is one, is the "
    "procedure: follow it.",
    "retryable=true means only that sending the identical call again at once is safe; it is not "
    "the next step.",
    "retryable=false means do not send it again unless next_step or verb says to.",
)


def test_the_registered_instructions_fit_the_host_cut() -> None:
    """Claude Code cuts server instructions at 4,096 characters, and the model
    sees only the text before the cut. Prevents rules a model never receives
    while the tests that read the module constant still pass."""
    assert build_server().instructions == INSTRUCTIONS
    assert _code_units(INSTRUCTIONS) <= _HOST_CUT


@pytest.mark.parametrize("rule", _FIRST_RULES)
def test_the_instructions_state_each_rule_against_a_lost_update_or_a_second_firing_first(rule: str) -> None:
    """Each rule sits wholly before 2,048 characters, the cut on Claude Code
    before 2.1.296, measured on the raw text the host cuts."""
    start, end = _span(INSTRUCTIONS, rule)

    assert end <= _OLDER_HOST_CUT, (rule, start, end)


def _verbs_that_always_carry_a_step() -> list[str]:
    """The verbs the instructions name in place of an explanation."""
    sentence = re.search(r"VERBS: (.+?) always carry a next_step", _flat(INSTRUCTIONS))
    assert sentence is not None
    named = re.split(r",\s*|\s+and\s+", sentence.group(1))
    assert named and all(re.fullmatch(r"[a-z_]+", verb) for verb in named), named
    return named


def test_every_verb_the_instructions_leave_unexplained_carries_a_next_step() -> None:
    """The instructions name some verbs without a gloss because every answer
    that carries one also carries a next_step, the procedure. Each verb that
    sentence names is reached, and every answer with it has a next_step.
    Prevents a verb that is named, unexplained, and answered bare."""
    answers = [answer for found in _answers().values() for answer in found]

    for verb in _verbs_that_always_carry_a_step():
        carrying = [answer for answer in answers if answer["recover"] == verb]
        assert carrying, verb
        assert [answer["reason"] for answer in carrying if not answer.get("next_step")] == [], verb


def test_every_recover_verb_is_explained_in_the_instructions_or_the_tool_that_answers_it() -> None:
    """Every ``recover`` value any row can return -- swg_write's rows,
    swg_release's, the shared rows, the handoff rows, each effect tool's own
    reasons and the input errors, taken from the code -- is named in the
    server instructions or in the description of each tool that returns it.
    An input error counts for the tools its function answers for. Prevents a
    verb (``write_again``, ``wait_then_reacquire``) that the agent is told to
    act on and nothing explains."""
    descriptions = _registered_descriptions()
    verbs = {(tool, answer["recover"]) for tool, answers in _answers().items() for answer in answers}
    inputs = {
        (tool, verb)
        for function, tools in _INPUT_ERROR_TOOLS.items()
        for _, verb in _client_errors(function)
        for tool in tools
    }
    unexplained = sorted(
        (tool, verb) for tool, verb in verbs | inputs
        if not (_names(INSTRUCTIONS, verb) or _names(descriptions[tool], verb))
    )

    assert set(_INPUT_ERROR_TOOLS) == _functions_with_client_errors()
    assert {tool for tools in _INPUT_ERROR_TOOLS.values() for tool in tools} <= set(descriptions)
    reached = {
        ("swg_write", "write_again"), ("swg_release", "release_again"),
        ("swg_effect_begin", "reconcile"), ("swg_effect_settle", "begin_again"),
        ("swg_effect_settle", "check_state"), ("swg_gate", "reread"),
    }
    assert reached <= verbs | inputs  # the derivation reached them
    # Each effect tool is credited only with its own reasons.
    assert ("swg_effect_begin", "check_state") not in verbs
    assert ("swg_effect_settle", "effect_done") not in verbs
    assert unexplained == []


#: FROZEN: whole sentences each registered description carries, so no clause can
#: be added inside one of them unseen. ``tests/mcp/test_what_a_write_checks.py``
#: shows the writes these say are not checked.
_WHOLE_SENTENCES = (
    (
        "swg_write",
        "That check knows only what this server last read or wrote, for all its callers together, so it "
        "misses another caller's change; swg_write_cas at your read's version, if above 0, catches it.",
    ),
    (
        "swg_write",
        "Right before you swg_write an existing file, swg_read (or swg_reacquire) it and build from what "
        "that returns, never from an older read.",
    ),
    (
        "swg_write",
        "The write can erase another writer's change unwarned when this server has not read or written "
        "the file since it started (your own file tools and a swg_read that answered file_not_found do "
        "not count), when the file is not managed (swg_status does not list it as enforced), or when it "
        "was deleted since the read.",
    ),
    (
        "swg_write_cas",
        "On a file that is not managed (swg_status does not list it as enforced) an outside edit is not "
        "seen, and at version 0 nothing is checked: the call replaces whatever the file holds.",
    ),
    (
        "swg_write_cas",
        "On version_mismatch, retryable=false means only not to resend that same call.",
    ),
    (
        "swg_write_cas",
        "Too many conflicts in a row on one path, other_holder included, answer cas_exhausted: stop then.",
    ),
    (
        "swg_effect_begin",
        "If so rejected, begin no key until your user or host says the store is fixed, then the first.",
    ),
    (
        "swg_effect_begin",
        "But report the keys and do not fire a retry key (/2, /3) unless you know the key before it was "
        "settled rejected, nor an effect you fired before or began with durable=false (for this date or "
        "release if it recurs), unless you know it did not and cannot still happen.",
    ),
    (
        "swg_effect_begin",
        "A basis takes 1 to 64 inputs, each file once; a link "
        "inside the workspace names the file it links to.",
    ),
    (
        "swg_effect_begin",
        "With no input of your own, swg_read the managed file the step depends on and pass that; if "
        "there is none, report it and ask which managed file to pass, since an empty basis is refused.",
    ),
    (
        "swg_effect_begin",
        "An input read at version 0 is not managed: no begin accepts it and no swg_gate confirms it, so "
        "report it, whatever the next_step says, and leave it out of both only if your user or host says "
        "to;",
    ),
    (
        "swg_effect_settle",
        "The caller whose swg_effect_begin was admitted holds the key and settles it.",
    ),
    (
        "swg_effect_settle",
        "A lookup that finds nothing is no proof unless it shows every write the target has applied, which a "
        "search or a list that can lag behind does not, and an effect the target has only accepted or queued may "
        "still happen or fail: do not settle the key until you can tell, and report it if you cannot.",
    ),
)


@pytest.mark.parametrize(("tool", "sentence"), _WHOLE_SENTENCES)
def test_each_description_carries_these_sentences_whole(tool: str, sentence: str) -> None:
    """What a staleness check knows and does not, what a conflict's flag
    means, how to wait out a landing commit, who settles a key, and what a
    basis takes. Prevents an agent that trusts a check that is not there, or
    one that reports every key it fired instead of settling it."""
    assert sentence in _flat(_registered_descriptions()[tool])


def test_no_text_calls_every_retryable_false_a_stop_or_sends_a_refused_read_to_reacquire_first() -> None:
    """``version_mismatch`` is ``retryable=false`` and is answered with a
    merge, so the flag alone never means stop. A reacquire while a peer's
    commit is landing drops every hold and returns the old bytes."""
    descriptions = {tool: _flat(text) for tool, text in _registered_descriptions().items()}

    assert "stops on retryable=false" not in descriptions["swg_write_cas"]
    assert "swg_reacquire, then swg_read again" not in descriptions["swg_read"]
    waiting, lasting = descriptions["swg_read"].split("If it stays denied past that,", 1)
    assert "with no swg_reacquire, whatever recover and detail say" in waiting
    holder_first, recording = lasting.split("swg_reacquire, swg_write what it returns", 1)
    assert "call swg_status" in holder_first
    assert (
        "wait about a minute and swg_read again, and report it after 30 minutes. Otherwise the bytes on disk were "
        "never recorded"
    ) in holder_first, "the recovery is for a file nobody holds"
    assert "then swg_read" in recording


def test_an_answer_the_server_builds_itself_with_an_unexplained_verb_is_given_a_next_step() -> None:
    """The refusals that skip the deny tables, read from the code, so a tool
    that starts to answer ``io_error``, or any verb the instructions leave
    unexplained, has to say what the agent does next.
    ``tests/mcp/test_following_next_steps.py`` reaches each of today's five."""
    calls = [
        node for node in ast.walk(ast.parse(inspect.getsource(server_module)))
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "_client_error_result"
    ]
    unexplained = [call for call in calls if ast.literal_eval(call.args[1]) in _verbs_that_always_carry_a_step()]

    assert [ast.literal_eval(call.args[0]) for call in unexplained] == ["io_error"] * 5
    for call in unexplained:
        [step] = [keyword.value for keyword in call.keywords if keyword.arg == "next_step"]
        assert getattr(deny, step.id).strip(), step.id


def test_the_instructions_say_who_owns_a_key_and_who_shares_a_hold() -> None:
    """Prevents a subagent that settles a key, or counts on a hold, as if the
    server knew it from the agent beside it."""
    text = _flat(INSTRUCTIONS)

    assert "Every caller of this server shares its holds." in text
    assert text.index("effect keys: this server's session.") < text.index("Settle rejected only when")
    assert "a write against its own last view of the file" in text


def test_reacquire_and_write_cas_say_they_drop_every_hold() -> None:
    """Both re-mint this session's attempt, which gives back every write grant
    it holds, not only the path named (measured). Prevents a holder that calls
    either and believes its other paths still keep peers out."""
    descriptions = _registered_descriptions()

    for tool in ("swg_reacquire", "swg_write_cas"):
        assert "drops every hold this session has" in _flat(descriptions[tool]), tool


def test_the_instructions_state_refuse_mode_retryable_and_who_honours_a_hold() -> None:
    """The instructions name the operator's switch, the release tool, what
    ``retryable`` means and does not, and the writers that take a held file
    anyway, with what the holder then sees. Prevents an agent reading a hold
    as a lock, or ``retryable: true`` as the step to take."""
    text = _flat(INSTRUCTIONS)

    assert _names(text, "SWG_ON_HELD") and _names(text, "swg_release")
    assert "retryable=true means only that sending the identical call again at once is safe" in text
    assert "it is not the next step" in text
    assert "only opted-in writers honour a hold" in text
    for writer in ("the Claude Code plugin's hooks", "displace-mode servers", "older volumes"):
        assert writer in text, writer
    assert "the holder then sees stale_view" in text


def test_the_instructions_give_the_hold_lifecycle() -> None:
    """What takes, keeps and drops a hold. How an agent tells its own holds
    is pinned with the status description, which carries it."""
    text = _flat(INSTRUCTIONS)

    assert "swg_write takes a write grant on the path it writes and keeps it after the write" in text
    assert "swg_reacquire and swg_write_cas, of any path, drop every hold this session has" in text
    assert "so does this server's normal exit" in text


def test_the_instructions_and_the_write_tool_tell_a_writer_to_release_a_finished_path_and_why() -> None:
    """The holder's duty, in both modes, where an agent reads it before its
    first write: release a path once finished, because other opted-in agents
    that write it wait until then, for up to 30 minutes. Prevents a holder
    that keeps every path it ever wrote while peers wait."""
    for text in (INSTRUCTIONS, _registered_descriptions()["swg_write"]):
        flat = _flat(text)
        assert "When you finish writing a path, swg_release it" in flat
        assert "until you do, other opted-in agents that write it wait, for up to 30 minutes" in flat


def test_the_status_description_gives_the_mode_the_holds_and_each_holder() -> None:
    """The registered swg_status description names ``on_held`` with its two
    values, ``held`` with null as cannot tell, and the per-path
    ``holder_agent_id`` and ``held_by`` with each value the code gives it.
    Prevents a null ``held`` read as "nothing held", the state in which a
    waiting agent would skip its own releases."""
    text = _flat(_registered_descriptions()["swg_status"])

    for token in ("on_held", *get_args(OnHeld), "held", "holder_agent_id", "held_by"):
        assert _names(text, token), token
    for value in sorted(set(status_module._HELD_BY.values())):
        assert _names(text, value), value
    assert "null means cannot tell, never that nothing is held" in text


async def _listed_over_stdio(workspace: Path, errlog: Path) -> list[str]:
    """The tool names a stdio client lists from the server, started as a host
    starts it, with its stderr in ``errlog``."""
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "ccs.mcp.server"],
        env={"PYTHONPATH": str(_SRC), "SWG_ROOT": str(workspace), "SWG_MANAGED": "data/**"},
        cwd=str(workspace),
    )
    with errlog.open("w") as stream:
        async with stdio_client(params, errlog=stream) as (read, write), ClientSession(read, write) as session:
            await asyncio.wait_for(session.initialize(), timeout=60)
            listed = await asyncio.wait_for(session.list_tools(), timeout=60)
    return [tool.name for tool in listed.tools]


def test_a_stdio_client_lists_thirteen_tools_with_the_effect_tools_among_them(tmp_path: Path) -> None:
    """``tools/list`` over a real stdio session lists the thirteen tools,
    ``swg_release`` and the two effect tools among them. Prevents a tool the
    in-process listing has but the transport a host uses does not serve."""
    workspace = tmp_path / "ws"
    _seed(workspace)
    errlog = tmp_path / "server.stderr"

    names = asyncio.run(_listed_over_stdio(workspace, errlog))

    assert sorted(names) == sorted(_TOOL_NAMES), errlog.read_text()
    assert len(names) == 13 and {"swg_release", "swg_effect_begin", "swg_effect_settle"} <= set(names)


def test_registered_tool_names_are_exactly() -> None:
    """The built server registers exactly the thirteen tools, whatever the
    coordinator it will attach to names as its reconciler. Prevents a tool
    added, dropped or hidden without this list changing with it."""
    tools = asyncio.run(build_server().list_tools())

    assert sorted(tool.name for tool in tools) == sorted(_TOOL_NAMES)


# --- fail-closed: unattached read/reacquire + IO errors ----------------------


def test_read_unattached_fails_closed(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        vol._endpoint = None
        result = _do_read(vol, config, "data/shared.txt")
        assert result.isError is True
        assert result.structuredContent["reason"] == "coordinator_unavailable"
    finally:
        stop_coordinator(tmp_path)


def test_reacquire_unattached_fails_closed(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        vol._endpoint = None
        result = _do_reacquire(vol, config, "data/shared.txt")
        assert result.isError is True
        assert result.structuredContent["reason"] == "coordinator_unavailable"
    finally:
        stop_coordinator(tmp_path)


def test_write_os_error_fails_closed(tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch) -> None:
    """A non-CoherenceError OSError (disk full / permission) from the underlying
    write must fail closed as a tool error, never escape to FastMCP."""
    _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        monkeypatch.setattr(vol, "write", lambda *a, **k: (_ for _ in ()).throw(PermissionError("disk")))
        result = _do_write(vol, config, "data/shared.txt", "x")
        assert result.isError is True
        assert result.structuredContent["reason"] == "io_error"
    finally:
        stop_coordinator(tmp_path)


# --- the lost token on commit refusals ----------------------------------------

_PAIR_KEYS = ("captured_generation", "owner_generation")


def _holds_exclusive(vol: CoherentVolume, holder: str, path: str) -> bool:
    status = vol.coordinator_status()
    assert status is not None, "the coordinator must be reachable to read its grant rows"
    rows = [row["states"] for row in status["sessions"] if row["agent_id"] == holder]
    return bool(rows) and rows[0].get(path) == "EXCLUSIVE"


def test_write_reclaimed_before_its_commit_is_commit_preempted_naming_the_lost_token(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch
) -> None:
    """swg_write's write is paused after its bytes reach disk until the sweep
    reclaims its grant (it sends nothing meanwhile, and ``/status`` heartbeats
    no one). The refusal keeps its recovery and adds the pair: the claim the
    pre-edit recorded at generation 0, against the reclaim's 1."""
    _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    # Whole-second ticks: a 2 s timeout reclaims 1-2 s after the grant, never
    # before the paused write has seen it held.
    vol = _vol(tmp_path, replace(fast_cfg, grant_heartbeat_timeout_sec=2))
    try:
        _do_read(vol, config, "data/shared.txt")
        holder = str(session_to_agent_id(vol.session_id, vol._incarnation))
        real_atomic_write = vol._atomic_write

        def write_then_wait_for_the_reclaim(abs_path: Path, data: bytes) -> None:
            real_atomic_write(abs_path, data)
            assert _holds_exclusive(vol, holder, "data/shared.txt"), "the write took no grant to lose"
            deadline = time.monotonic() + 30.0
            while _holds_exclusive(vol, holder, "data/shared.txt"):
                assert time.monotonic() < deadline, "the sweep never reclaimed the paused write's grant"
                time.sleep(0.05)

        monkeypatch.setattr(vol, "_atomic_write", write_then_wait_for_the_reclaim)
        result = _do_write(vol, config, "data/shared.txt", "v2")

        assert result.isError is True
        sc = result.structuredContent
        assert (sc["reason"], sc["recover"], sc["retryable"]) == (
            "commit_preempted", "reacquire_and_reconcile", False,
        )
        assert (sc["captured_generation"], sc["owner_generation"]) == (0, 1)
        assert "reclaimed by the coordinator sweep" in sc["detail"]
    finally:
        stop_coordinator(tmp_path)


def test_write_cas_refusal_carries_no_pair_keys(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """swg_write_cas commits from a fresh incarnation whose read records no
    claim, so its refusal from the coordinator carries neither key, never a
    null. A holds the grant after its write, so B is refused other_holder."""
    _seed(tmp_path, content=b"v1")
    config = _config(tmp_path)
    vol_a, vol_b = _vol(tmp_path, fast_cfg), _vol(tmp_path, fast_cfg)
    try:
        _do_read(vol_a, config, "data/shared.txt")
        assert _do_write(vol_a, config, "data/shared.txt", "v2-from-a").isError is False

        result = _do_write_cas(vol_b, config, {}, "data/shared.txt", 2, "v3-from-b")

        assert result.isError is True
        sc = result.structuredContent
        assert (sc["reason"], sc["current_version"]) == ("other_holder", 2)
        assert not set(_PAIR_KEYS) & set(sc)
    finally:
        stop_coordinator(tmp_path)


# --- swg_gate answers a pre-fire verdict and nothing else ---------------------

_RECORD_KEYS = ("state", "record", "idempotency_key", "payload_digest")


def test_gate_proceed_carries_the_verdict_and_no_outcome_record_field(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Permanent: swg_gate is a pre-fire verdict and records nothing about the
    effect or its outcome. Its proceed answer is exactly the decision and the
    comparands it checked; an outcome is recorded only through the
    effect-outcome record's own verbs, never answered here."""
    _seed(tmp_path)
    config = _config(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        read = _do_read(vol, config, "data/shared.txt").structuredContent
        result = _do_gate(vol, config, "data/shared.txt", read["version"], read["owner_generation"])

        assert result.isError is False
        body = result.structuredContent
        assert set(body) == {"decision", "path", "version", "owner_generation"}
        assert body["decision"] == "proceed"
        assert not set(_RECORD_KEYS) & set(body)
    finally:
        stop_coordinator(tmp_path)


def test_gate_takes_no_effect_record_input() -> None:
    """Permanent: swg_gate takes the path and the comparands only, so no
    caller can hand it a key or digest to record an outcome under."""
    tools = {tool.name: tool for tool in asyncio.run(build_server().list_tools())}

    assert set(tools["swg_gate"].inputSchema["properties"]) == {
        "path", "expected_version", "expected_generation",
    }
