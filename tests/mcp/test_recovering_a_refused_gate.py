"""What brings a refused ``swg_gate`` back, on a real coordinator.

``swg_gate``'s step and the tools' descriptions make claims about what ends a
read for the gate and what restores it. Each test here is one such claim: the
acts in the order the step gives them, and the order it warns against.

What these do not prove: one machine and loopback only, the Python coordinator
only, and scripted acts rather than a model reading the words.
"""

from __future__ import annotations

import shutil
from collections.abc import Callable, Iterator
from pathlib import Path
from uuid import uuid4

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli._coherence_client import CoordinatorUnavailable, resolve_endpoint
from ccs.cli._coherence_client import post as coordinator_post
from ccs.mcp.server import (
    EffectBasisInput,
    EffectBeginCall,
    EffectSettleCall,
    _do_effect_begin,
    _do_effect_settle,
    _do_gate,
    _do_reacquire,
    _do_read,
    _do_release,
    _do_status,
    _do_write,
    _do_write_cas,
)
from ccs.mcp.session import SessionConfig

_FIRST = "data/first.md"
_SECOND = "data/second.md"
_THIRD = "data/third.md"
#: Tracked by default, and outside the managed globs below.
_UNENFORCED = "docs/plans/plan.md"
#: Neither managed nor tracked.
_UNMANAGED = "notes/free.md"
_KEY = "billing/invoice-0042/charge"

_Pair = tuple[int, int | None]


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


@pytest.fixture
def workspace(tmp_path: Path) -> Iterator[Path]:
    for rel in (_FIRST, _SECOND, _THIRD, _UNENFORCED, _UNMANAGED):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("base\n")
    yield tmp_path
    stop_coordinator(tmp_path)


@pytest.fixture
def connect(workspace: Path, fast_cfg: LifecycleConfig) -> Callable[[], CoherentVolume]:
    """Start one more server: each has its own volume, as each process does."""
    return lambda: CoherentVolume(workspace, managed=("data/**",), on_error="strict", config=fast_cfg)


@pytest.fixture
def config(workspace: Path) -> SessionConfig:
    return SessionConfig(root=workspace.resolve(), managed=("data/**",))


def _read(vol: CoherentVolume, config: SessionConfig, rel: str) -> _Pair:
    body = _do_read(vol, config, rel).structuredContent
    return body["version"], body["owner_generation"]


def _gate(vol: CoherentVolume, config: SessionConfig, rel: str, pair: _Pair) -> str:
    """``proceed``, or the reason of the refusal."""
    body = _do_gate(vol, config, rel, *pair).structuredContent
    return body.get("decision") or body["reason"]


# --- what ends a read for the gate ------------------------------------------


def test_two_callers_that_each_reacquire_first_refuse_each_other_and_reading_first_ends_it(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """Two callers of one server, each with its own input, take turns:
    reacquire, read, and the other caller does the same before the gate. Every
    round refuses, though nobody changed a file. One read each, with no
    reacquire, lets both proceed."""
    server = connect()

    for _round in range(3):
        _do_reacquire(server, config, _FIRST)
        first = _read(server, config, _FIRST)
        _do_reacquire(server, config, _SECOND)
        second = _read(server, config, _SECOND)
        assert _gate(server, config, _FIRST, first) == "stale_view"
        _do_reacquire(server, config, _FIRST)
        assert _gate(server, config, _SECOND, second) == "stale_view"

    first, second = _read(server, config, _FIRST), _read(server, config, _SECOND)
    assert [_gate(server, config, _FIRST, first), _gate(server, config, _SECOND, second)] == ["proceed", "proceed"]


def test_a_refused_gate_answers_the_step_that_reads_before_it_reacquires(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The tool itself answers the gate's own step. The step the other tools
    give for ``stale_view`` starts with the reacquire that refused this one."""
    server = connect()
    decided_from = _read(server, config, _FIRST)
    _do_reacquire(server, config, _SECOND)

    refused = _do_gate(server, config, _FIRST, *decided_from).structuredContent

    assert refused["reason"] == "stale_view"
    assert refused["next_step"].startswith(
        "Do not take the external action, and do not start with swg_reacquire"
    )


@pytest.mark.parametrize("stale_by", [0, 5], ids=["admitted", "refused"])
def test_a_compare_and_swap_of_another_file_ends_the_reads_and_reading_again_restores_them(
    connect: Callable[[], CoherentVolume], config: SessionConfig, stale_by: int
) -> None:
    """An agent that records its decision with ``swg_write_cas`` and gates its
    inputs next is refused every round until it reads them again in between."""
    server = connect()
    decided_from = _read(server, config, _FIRST)
    version, _generation = _read(server, config, _SECOND)

    recorded = _do_write_cas(server, config, {}, _SECOND, version + stale_by, "decision\n")

    assert recorded.isError is bool(stale_by)
    assert _gate(server, config, _FIRST, decided_from) == "stale_view"
    assert _gate(server, config, _FIRST, _read(server, config, _FIRST)) == "proceed"


def test_a_plain_write_of_another_file_leaves_the_reads(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The texts name ``swg_reacquire`` and ``swg_write_cas`` and leave
    ``swg_write`` out."""
    server = connect()
    decided_from = _read(server, config, _FIRST)
    _read(server, config, _SECOND)

    assert _do_write(server, config, _SECOND, "decision\n").isError is False

    assert _gate(server, config, _FIRST, decided_from) == "proceed"


# --- a round that refuses two files for different causes ----------------------


def _leave_unrecorded(workspace: Path, rel: str) -> None:
    """An edit that starts and ends without a commit takes the content's record."""
    endpoint, edit = resolve_endpoint(workspace), {"session_id": str(uuid4()), "path": rel}
    assert coordinator_post(endpoint, "/hooks/pre-edit", edit)["ok"] is True
    ended = coordinator_post(endpoint, "/hooks/post-edit", {**edit, "content_hash": None, "success": False})
    assert ended["ok"] is True


def test_a_round_with_a_file_with_no_recorded_content_ends_when_that_files_step_goes_first(
    connect: Callable[[], CoherentVolume], config: SessionConfig, workspace: Path
) -> None:
    """One file holds because nothing records its content, the other because a
    reacquire ended its read. The first one's step says it goes before the
    other, whose first act is to read every file: that alone leaves the first
    file held, and the first one's step ends with both read again."""
    server = connect()
    _leave_unrecorded(workspace, _FIRST)
    second = _read(server, config, _SECOND)
    _do_reacquire(server, config, _FIRST)
    first = _read(server, config, _FIRST)

    unrecorded = _do_gate(server, config, _FIRST, *first).structuredContent
    stale = _do_gate(server, config, _SECOND, *second).structuredContent
    assert (unrecorded["hold_cause"], unrecorded["reason"], stale["reason"]) == (
        "content_claim_absent", "stale_view", "stale_view",
    )
    assert "follow this step before theirs" in unrecorded["next_step"]
    assert "do not start with swg_reacquire" in stale["next_step"]

    first, second = _read(server, config, _FIRST), _read(server, config, _SECOND)
    assert [_gate(server, config, _FIRST, first), _gate(server, config, _SECOND, second)] == ["stale_view", "proceed"]

    assert _do_status(server, config).structuredContent["per_path"][_FIRST].get("held_by") != "another_agent"
    held = _do_reacquire(server, config, _FIRST).structuredContent["content"]
    assert _do_write(server, config, _FIRST, held).isError is False
    assert _do_release(server, config, _FIRST).isError is False
    first, second = _read(server, config, _FIRST), _read(server, config, _SECOND)
    assert [_gate(server, config, _FIRST, first), _gate(server, config, _SECOND, second)] == ["proceed", "proceed"]


def _write_back(vol: CoherentVolume, config: SessionConfig, rel: str) -> None:
    held = _do_reacquire(vol, config, rel).structuredContent["content"]
    assert _do_write(vol, config, rel, held).isError is False


def test_a_round_with_a_file_edited_outside_ends_when_the_first_step_records_that_file_too(
    connect: Callable[[], CoherentVolume], config: SessionConfig, workspace: Path
) -> None:
    """Recording the first file does not clear the other's refused read, however
    often it is done, so the step that goes first names the write that does."""
    server = connect()
    _leave_unrecorded(workspace, _FIRST)
    first, second = _read(server, config, _FIRST), _read(server, config, _SECOND)
    (workspace / _SECOND).write_text("edited outside\n")
    refused = _do_gate(server, config, _FIRST, *first).structuredContent
    assert refused["hold_cause"] == "content_claim_absent"
    assert _gate(server, config, _SECOND, second) != "proceed"

    for _pass in range(2):
        _write_back(server, config, _FIRST)
        assert _do_release(server, config, _FIRST).isError is False
        assert _do_read(server, config, _SECOND).structuredContent["reason"] == "stale_view"

    assert "Once no other agent holds it, swg_reacquire that file, swg_write what it returns" in refused["next_step"]
    status = _do_status(server, config).structuredContent
    assert status["held"] is not None and "held_by" not in status["per_path"][_SECOND]
    _write_back(server, config, _SECOND)
    first, second = _read(server, config, _FIRST), _read(server, config, _SECOND)
    assert [_gate(server, config, _FIRST, first), _gate(server, config, _SECOND, second)] == ["proceed", "proceed"]


# --- what a reacquire does not clear -----------------------------------------


def test_a_file_that_is_not_managed_keeps_its_null_generation_through_a_reacquire(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    server = connect()

    assert _read(server, config, _UNMANAGED) == (0, None)
    assert _do_reacquire(server, config, _UNMANAGED).isError is False
    assert _read(server, config, _UNMANAGED) == (0, None)
    assert _gate(server, config, _UNMANAGED, (0, None)) == "missing_comparand"


def test_an_outside_edit_of_an_unenforced_file_keeps_its_null_until_a_write_records_it(
    connect: Callable[[], CoherentVolume], config: SessionConfig, workspace: Path
) -> None:
    server = connect()
    assert _read(server, config, _UNENFORCED)[1] is not None
    (workspace / _UNENFORCED).write_text("edited outside\n")

    assert _read(server, config, _UNENFORCED)[1] is None
    held = _do_reacquire(server, config, _UNENFORCED).structuredContent["content"]
    assert _read(server, config, _UNENFORCED)[1] is None

    assert _do_write(server, config, _UNENFORCED, held).isError is False
    assert _gate(server, config, _UNENFORCED, _read(server, config, _UNENFORCED)) == "proceed"


def test_a_peer_that_writes_again_after_the_reacquire_leaves_a_null_that_one_more_clears(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """Why the ``missing_comparand`` detail repeats from the reacquire before
    it reports: the second null is a race, not a coordinator that cannot
    confirm the grant."""
    server, peer = connect(), connect()
    _read(server, config, _FIRST)
    for content in ("peer one\n", "peer two\n"):
        _read(peer, config, _FIRST)
        assert _do_write(peer, config, _FIRST, content).isError is False
        assert _read(server, config, _FIRST)[1] is None
        if content == "peer one\n":
            _do_reacquire(server, config, _FIRST)

    _do_reacquire(server, config, _FIRST)
    assert _gate(server, config, _FIRST, _read(server, config, _FIRST)) == "proceed"


def test_a_renamed_input_is_a_read_refusal_with_no_step_of_its_own(
    connect: Callable[[], CoherentVolume], config: SessionConfig, workspace: Path
) -> None:
    """The step stops here, and says that no file is at the path: a rename
    gives the same answer as a deletion."""
    server = connect()
    decided_from = _read(server, config, _FIRST)
    (workspace / _FIRST).rename(workspace / "data/renamed.md")

    refused = _do_read(server, config, _FIRST).structuredContent

    assert _do_gate(server, config, _FIRST, *decided_from).isError is True
    assert (refused["reason"], "next_step" in refused) == ("file_not_found", False)


# --- an effect key begun before the gate -------------------------------------


def _basis(vol: CoherentVolume, config: SessionConfig) -> list[EffectBasisInput]:
    body = _do_read(vol, config, _FIRST).structuredContent
    return [EffectBasisInput(
        _FIRST, body["version"], owner_generation=body["owner_generation"], registration=body.get("registration")
    )]


def _begin(vol: CoherentVolume, config: SessionConfig, key: str, payload: str) -> str:
    """The recorded state of an admitted begin, or the reason of its refusal."""
    body = _do_effect_begin(vol, config, EffectBeginCall(key, payload, _basis(vol, config))).structuredContent
    return body.get("reason") or body["state"]


def test_a_key_begun_before_a_refused_gate_is_settled_rejected_and_its_retry_key_takes_the_new_payload(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The input moved between the begin and the gate, so the agent would send
    something else. Without the rejected settle the key records a payload that
    was never sent, or stays unknown for every later session."""
    server, later = connect(), connect()
    decided_from = _read(server, config, _FIRST)
    assert _begin(server, config, _KEY, "charge 100") == "unknown"
    _read(later, config, _FIRST)
    assert _do_write(later, config, _FIRST, "price 70\n").isError is False
    assert _gate(server, config, _FIRST, decided_from) == "stale_view"
    _do_reacquire(server, config, _FIRST)
    assert _begin(later, config, _KEY, "charge 70") == "effect_outcome_unknown"

    settled = _do_effect_settle(server, EffectSettleCall(_KEY, "rejected", "never sent"))

    assert settled.structuredContent["state"] == "rejected"
    assert _begin(server, config, _KEY, "charge 70") == "effect_payload_mismatch"
    assert _begin(server, config, f"{_KEY}/2", "charge 70") == "unknown"


def test_a_key_settled_unfired_is_free_for_another_agent_so_its_own_agent_never_fires_under_it(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """An agent that has not fired its key settles it rejected and stops. If
    it is then told to go on and acts under that key, nothing stops it: the
    gate proceeds, and only its settle is refused. Another agent has the retry
    key by then, so the effect happens twice. Under the retry key one of the
    two is refused."""
    server, other = connect(), connect()
    assert _begin(server, config, _KEY, "charge 100") == "unknown"
    assert _do_effect_settle(server, EffectSettleCall(_KEY, "rejected", "never sent")).isError is False

    assert _gate(server, config, _FIRST, _read(server, config, _FIRST)) == "proceed"
    assert _begin(other, config, _KEY, "charge 100") == "effect_key_rejected"
    assert _begin(other, config, f"{_KEY}/2", "charge 100") == "unknown"

    fired_anyway = _do_effect_settle(server, EffectSettleCall(_KEY, "confirmed", "receipt 42")).structuredContent
    assert (fired_anyway["reason"], fired_anyway["state"]) == ("effect_already_settled", "rejected")
    assert _begin(server, config, f"{_KEY}/2", "charge 100") == "effect_outcome_unknown"


def test_a_lost_store_admits_a_settled_key_again_so_the_rule_covers_every_later_begin(
    connect: Callable[[], CoherentVolume], config: SessionConfig, workspace: Path
) -> None:
    """The rule names a key settled after ``durable=true``, not after its last
    begin: when the store is deleted the record is gone, and a new begin of
    that key is admitted with ``durable=true`` although it was settled."""
    server = connect()
    pair = _read(server, config, _FIRST)
    call = EffectBeginCall(_KEY, "charge 100", [EffectBasisInput(_FIRST, pair[0], owner_generation=pair[1])])
    assert _do_effect_begin(server, config, call).structuredContent["durable"] is True
    assert _do_effect_settle(server, EffectSettleCall(_KEY, "confirmed", "receipt 42")).isError is False
    assert _begin(server, config, _KEY, "charge 100") == "effect_already_confirmed"

    server.close()
    stop_coordinator(workspace)
    shutil.rmtree(workspace / ".coherence")
    server = connect()
    pair = _read(server, config, _FIRST)
    call = EffectBeginCall(_KEY, "charge 100", [EffectBasisInput(_FIRST, pair[0], owner_generation=pair[1])])
    admitted = _do_effect_begin(server, config, call).structuredContent

    assert (admitted["state"], admitted["durable"]) == ("unknown", True)


# --- a coordinator that was only slow ----------------------------------------


def test_a_settle_sent_after_a_read_that_timed_out_is_recorded_and_the_server_works_on(
    connect: Callable[[], CoherentVolume], config: SessionConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``coordinator_unavailable`` can be a coordinator that was slow once. A
    settle sent then lands, and ``swg_status`` is how the agent learns that no
    restart is needed; a restart would strand the other callers' keys."""
    server = connect()
    assert _begin(server, config, _KEY, "charge 100") == "unknown"
    real_post = coherent_volume_module._coordinator_post
    slow = iter([True])

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path == "/hooks/pre-read" and next(slow, False):
            raise CoordinatorUnavailable("timed out")
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)

    refused = _do_read(server, config, _FIRST).structuredContent
    settled = _do_effect_settle(server, EffectSettleCall(_KEY, "confirmed", "receipt 42")).structuredContent

    assert (refused["reason"], refused["recover"]) == ("coordinator_unavailable", "stop_and_report")
    assert "call swg_effect_settle once for each effect key" in refused["next_step"]
    assert "the coordinator was only slow: report that, and that no restart is needed" in refused["next_step"]
    assert settled["state"] == "confirmed"
    status = _do_status(server, config).structuredContent
    assert (status["coordinator"], status["per_path"] is None) == ("on", False)
    assert _do_read(server, config, _FIRST).isError is False


def test_a_settle_that_was_never_sent_is_recorded_when_it_is_sent_once_more(
    connect: Callable[[], CoherentVolume], config: SessionConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A settle answers ``coordinator_unavailable`` only when it never left, so
    sending it again cannot settle twice. A restart instead would leave the key
    to a reconciler, although the coordinator answers."""
    server = connect()
    assert _begin(server, config, _KEY, "charge 100") == "unknown"
    real_post = coherent_volume_module._coordinator_post
    busy = iter([True])

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path == "/hooks/effect-settle" and next(busy, False):
            raise CoordinatorUnavailable("connection refused", never_sent=True)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)
    settle = EffectSettleCall(_KEY, "confirmed", "receipt 42")

    refused = _do_effect_settle(server, settle).structuredContent
    status = _do_status(server, config).structuredContent

    assert (refused["reason"], status["coordinator"]) == ("coordinator_unavailable", "on")
    assert "send this settle once more, unless you already have" in refused["next_step"]
    assert _do_effect_settle(server, settle).structuredContent["state"] == "confirmed"


def test_a_coordinator_that_is_gone_does_not_answer_the_status_as_a_slow_one_does(
    connect: Callable[[], CoherentVolume], config: SessionConfig, workspace: Path
) -> None:
    server = connect()
    _read(server, config, _FIRST)
    stop_coordinator(workspace)

    assert _do_read(server, config, _FIRST).structuredContent["reason"] == "coordinator_unavailable"
    assert _do_status(server, config).structuredContent["coordinator"] == "unknown"


def test_a_write_that_timed_out_can_hold_the_path_until_it_is_released(
    workspace: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The coordinator took the grant and its answer was lost. No restart is
    reported after a slow coordinator, so nothing else gives the grant back."""
    refuse = SessionConfig(root=workspace.resolve(), managed=("data/**",), on_held="refuse")
    server, peer = (
        CoherentVolume(workspace, managed=refuse.managed, on_error="strict", on_held="refuse", config=fast_cfg)
        for _ in range(2)
    )
    _read(server, refuse, _FIRST)
    real_post = coherent_volume_module._coordinator_post
    lost = iter([True])

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        answer = real_post(endpoint, path, payload, **kwargs)
        if path == "/hooks/pre-edit" and next(lost, False):
            raise CoordinatorUnavailable("timed out")
        return answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)

    refused = _do_write(server, refuse, _FIRST, "mine\n").structuredContent
    _do_reacquire(peer, refuse, _FIRST)
    blocked = _do_write(peer, refuse, _FIRST, "theirs\n").structuredContent
    assert (refused["reason"], blocked["reason"]) == ("coordinator_unavailable", "other_holder")
    assert "call swg_release on this path last, before you report" in refused["next_step"]

    assert _do_release(server, refuse, _FIRST).isError is False
    _do_reacquire(peer, refuse, _FIRST)
    assert _do_write(peer, refuse, _FIRST, "theirs\n").isError is False


def test_a_restarted_server_cannot_settle_the_key_and_is_told_who_can(
    connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The restarted server is a new session. The key stays unknown for it: a
    begin and a settle are both refused, so the step sends the agent to a
    person instead of round again."""
    assert _begin(connect(), config, _KEY, "charge 100") == "unknown"
    restarted = connect()

    refused = _do_effect_settle(restarted, EffectSettleCall(_KEY, "confirmed", "receipt 42")).structuredContent

    assert (refused["reason"], refused["state"]) == ("effect_not_owner", "unknown")
    assert "A restarted server is another session too" in refused["next_step"]
    assert "only a reconciler they name can settle it then" in refused["next_step"]
    assert _begin(restarted, config, _KEY, "charge 100") == "effect_outcome_unknown"
