# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The coordinator epoch over HTTP: which answers carry the number, which
requests carry it back, and what a commit route answers when it is refused.

A pre-read or a pre-edit that asks is answered with the number its answer rests
on: a pre-read's comes from the same read as the row, a pre-edit's is read
before the acquire. No other answer changes. A commit may name one. The
registries here do not compare it, so a commit is admitted whatever it names,
and the refusals of one that does are scripted at the service the routes call.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from ccs.core.exceptions import CasUnissuable, CoherenceError, EpochRefused
from ccs.core.states import MESIState
from ccs.core.types import ConflictDetail, EpochClaim, MultiCommitConflict
from tests.test_basis_gate_http import _desk_at
from tests.test_claude_code_coordinator_server import (
    _bytes_hash,
    _claimed,
    _degrade_body,
    _denied,
    _hand_off,
    _PlanDesk,
    _stale_reader,
)

_PATH = "plan.md"
_ASK = {"want_coordinator_epoch": True}
_WIDE = {"want_owner_generation": True}  # as a volume sends it: no hook's read
_NOT_ASKED = pytest.mark.parametrize("sent", [False, None, "true", 1, [True]], ids=repr)
_REASONS = ("epoch_stale", "epoch_required")


@pytest.fixture
def desk(tmp_path: Path) -> Iterator[_PlanDesk]:
    with _desk_at(tmp_path, strict=False) as warn_desk:
        _set_epoch(warn_desk, "5")
        yield warn_desk


@pytest.fixture
def strict_desk(tmp_path: Path) -> Iterator[_PlanDesk]:
    with _desk_at(tmp_path, strict=True) as strict:
        _set_epoch(strict, "5")
        yield strict


def _set_epoch(desk: _PlanDesk, epoch: str) -> None:
    desk.coordinator.registry._coordinator_epoch = epoch  # noqa: SLF001 - stands for a store whose number rose


def _sid() -> str:
    return str(uuid.uuid4())


def _rows(desk: _PlanDesk) -> tuple[object, dict]:
    """The row of ``plan.md`` and every agent's state on it."""
    registry = desk.coordinator.registry
    artifact_id = registry.lookup_artifact_id_by_name(_PATH)
    return artifact_id, {} if artifact_id is None else registry.get_state_map(artifact_id)


def _no_number() -> str:
    raise RuntimeError("the store holds no number for this tenant")


# --- pre-read: which answers carry the number -------------------------------------


def _first_observation(desk: _PlanDesk, **ask: Any) -> dict:
    return desk.read(_sid(), **ask)


def _held(desk: _PlanDesk, **ask: Any) -> dict:
    who = _sid()
    desk.read(who)
    return desk.read(who, **ask)


def _held_with_other_bytes(desk: _PlanDesk, **ask: Any) -> dict:
    who = _sid()
    desk.read(who)
    return desk.read(who, content_hash=_bytes_hash(b"edited by hand"), **ask)


def _first_read_of_a_recorded_file(desk: _PlanDesk, **ask: Any) -> dict:
    desk.read(_sid())
    return desk.read(_sid(), **ask)


def _stale(desk: _PlanDesk, **ask: Any) -> dict:
    reader, _writer = _stale_reader(desk)
    return desk.read(reader, **_WIDE, **ask)


def _untracked(desk: _PlanDesk, **ask: Any) -> dict:
    return desk.post("/hooks/pre-read", _sid(), path="src/main.py", **ask)


def _row_gone(desk: _PlanDesk, **ask: Any) -> dict:
    desk.read(_sid())
    registry = desk.coordinator.registry
    for name in ("get_artifact_and_generation", "get_artifact_generation_and_epoch"):
        setattr(registry, name, lambda _artifact_id: None)
    return desk.read(_sid(), **ask)


_CARRIES = (_first_observation, _held, _held_with_other_bytes, _first_read_of_a_recorded_file, _stale)


def _stable(answer: dict) -> dict:
    """``answer`` without what differs between two runs of one scenario: the
    times and the session a warning names, and its text, which repeats them."""
    seen = dict(answer)
    seen.pop("hookSpecificOutput", None)
    if "summary" in seen:
        seen["summary"] = sorted(seen["summary"])
    return seen


@pytest.mark.parametrize("read", _CARRIES, ids=lambda read: read.__name__.strip("_"))
def test_an_admitted_pre_read_that_asks_gains_the_number_and_nothing_else(
    read: Callable[..., dict], tmp_path: Path
) -> None:
    answers = []
    for name, ask in (("asked", _ASK), ("unasked", {})):
        (tmp_path / name).mkdir()
        with _desk_at(tmp_path / name, strict=False) as desk:
            _set_epoch(desk, "5")
            answers.append(read(desk, **ask))
    asked, unasked = answers
    assert "version" in unasked or "hookSpecificOutput" in unasked, unasked
    assert "coordinator_epoch" not in unasked
    assert asked.pop("coordinator_epoch") == "5"
    assert set(asked) == set(unasked)
    assert _stable(asked) == _stable(unasked)


@pytest.mark.parametrize("read", [_untracked, _row_gone], ids=lambda read: read.__name__.strip("_"))
def test_a_pre_read_that_reports_no_version_carries_no_number(read: Callable[..., dict], desk: _PlanDesk) -> None:
    assert read(desk, **_ASK) == {"status": "fresh"}


def _stale_with_other_bytes(desk: _PlanDesk, **ask: Any) -> dict:
    return _stale(desk, content_hash=_bytes_hash(b"edited by hand"), **ask)


def _stale_with_no_hash(desk: _PlanDesk, **ask: Any) -> dict:
    return _stale(desk, content_hash=None, **ask)


def _stale_on_a_file_with_no_recorded_content(desk: _PlanDesk, **ask: Any) -> dict:
    """The coordinator knows the file and no content of it, so it cannot tell
    what the bytes are. The deny's ``hash_differs`` is false here too."""
    reader = _sid()
    desk.read(reader, content_hash=None)
    desk.edit(_sid())
    return desk.read(reader, **_WIDE, **ask)


def test_a_strict_deny_carries_the_number_of_a_version_whose_content_was_read(strict_desk: _PlanDesk) -> None:
    reader, _writer = _stale_reader(strict_desk)
    unasked = strict_desk.read(reader, **_WIDE)
    answer = strict_desk.read(reader, **_WIDE, **_ASK)
    assert _denied(answer) and _denied(unasked)
    assert (answer.pop("coordinator_epoch"), answer["summary"]["current_version"]) == ("5", 2)
    assert answer["summary"]["hash_differs"] is False
    assert _stable(answer) == _stable(unasked)


@pytest.mark.parametrize(
    "read",
    [_held_with_other_bytes, _stale_with_other_bytes, _stale_with_no_hash, _stale_on_a_file_with_no_recorded_content],
    ids=lambda read: read.__name__.strip("_"),
)
def test_a_strict_deny_of_bytes_that_are_not_known_to_be_that_content_carries_no_number(
    read: Callable[..., dict], strict_desk: _PlanDesk
) -> None:
    answer = read(strict_desk, **_ASK)
    assert _denied(answer)
    assert "coordinator_epoch" not in answer


def test_the_number_of_a_strict_deny_is_the_one_its_row_was_read_under(strict_desk: _PlanDesk) -> None:
    """The store advances once the row was read: the answer is about that row."""
    reader, _writer = _stale_reader(strict_desk)
    registry = strict_desk.coordinator.registry
    read = registry.get_agent_state

    def advanced(*args: object) -> object:
        _set_epoch(strict_desk, "6")
        return read(*args)

    registry.get_agent_state = advanced
    answer = strict_desk.read(reader, **_WIDE, **_ASK)
    assert _denied(answer)
    assert answer["coordinator_epoch"] == "5"


@_NOT_ASKED
def test_only_true_asks_a_pre_read_for_the_number(sent: object, desk: _PlanDesk) -> None:
    assert "coordinator_epoch" not in desk.read(_sid(), want_coordinator_epoch=sent)


def test_the_number_of_a_pre_read_is_the_one_its_row_was_read_under(desk: _PlanDesk) -> None:
    """The number moves right after the row was read. The answer still carries
    the one that came with it, on a registry that reads both at once and on one
    that cannot."""
    registry, who = desk.coordinator.registry, _sid()
    desk.read(who)
    pair_read = registry.get_artifact_and_generation

    def pair_then_a_raise(artifact_id: uuid.UUID) -> object:
        found = pair_read(artifact_id)
        _set_epoch(desk, "6")
        return found

    registry.get_artifact_and_generation = pair_then_a_raise
    assert desk.read(who, **_ASK)["coordinator_epoch"] == "5"

    registry.get_artifact_generation_and_epoch = lambda artifact_id: (*pair_read(artifact_id), "7")
    assert desk.read(who, **_ASK)["coordinator_epoch"] == "7"


@pytest.mark.parametrize(("peer_commits", "number"), [(False, "6"), (True, "5")], ids=["peer reads", "peer commits"])
def test_a_read_overtaken_while_it_records_content_answers_with_the_number_of_the_row_it_answers_for(
    peer_commits: bool, number: str, desk: _PlanDesk
) -> None:
    """The row holds no content when it is read. Before this read records its
    own, a peer records some, and the number rises. A read is then classified
    against the row read again, at the same version. After a peer's commit the
    first row stands, so a commit on it is refused by its version."""
    desk.post("/hooks/pre-bash", _sid(), command=f"cat {_PATH}")
    registry, peer = desk.coordinator.registry, _sid()
    pair_read, numbers = registry.get_artifact_and_generation, []

    def numbered(artifact_id: uuid.UUID) -> object:
        found = pair_read(artifact_id)
        numbers.append(str(5 + len(numbers)))
        if len(numbers) == 1:
            desk.read(peer)
            if peer_commits:
                desk.post("/hooks/post-edit-cas", peer, content_hash=_bytes_hash(b"theirs"), expected_version=1)
        return found and (*found, numbers[-1])

    registry.get_artifact_generation_and_epoch = numbered
    answer = desk.read(_sid(), **_WIDE, **_ASK)
    assert numbers == ["5", "6"]
    assert answer["coordinator_epoch"] == number


def test_asking_for_the_number_does_not_make_a_read_a_hook_read(strict_desk: _PlanDesk) -> None:
    """A hook session's second read after a strict stale deny is admitted. A
    client that asks for the number recovers by itself, so its deny stays."""
    readers = {"hook": {}, "client": _ASK}
    sids = {name: _sid() for name in readers}
    for sid in sids.values():
        strict_desk.read(sid)
    strict_desk.commit(_sid(), b"v2\n")
    denied = {name: [_denied(strict_desk.read(sids[name], **ask)) for _ in range(2)] for name, ask in readers.items()}
    assert denied == {"hook": [True, False], "client": [True, True]}


# --- pre-edit ---------------------------------------------------------------------


def _edit_unseen(desk: _PlanDesk, **ask: Any) -> dict:
    return desk.edit(_sid(), **ask)


def _edit_after_a_read(desk: _PlanDesk, **ask: Any) -> dict:
    who = _sid()
    desk.read(who)
    return desk.edit(who, **ask)


def _edit_of_a_held_file(desk: _PlanDesk, **ask: Any) -> dict:
    who = _sid()
    desk.edit(who)
    return desk.edit(who, **ask)


def _edit_over_another_holder(desk: _PlanDesk, **ask: Any) -> dict:
    desk.edit(_sid())
    return desk.edit(_sid(), **ask)


def _edit_after_an_edit_by_hand(desk: _PlanDesk, **ask: Any) -> dict:
    who = _sid()
    desk.commit(who, b"v2\n")
    desk.file.write_bytes(b"edited by hand\n")
    return desk.edit(who, content_hash=_bytes_hash(b"edited by hand\n"), **ask)


_EDITS = (
    _edit_unseen, _edit_after_a_read, _edit_of_a_held_file, _edit_over_another_holder, _edit_after_an_edit_by_hand,
)


@pytest.mark.parametrize("edit", _EDITS, ids=lambda edit: edit.__name__.strip("_"))
def test_an_admitted_pre_edit_that_asks_gains_the_number_and_nothing_else(
    edit: Callable[..., dict], tmp_path: Path
) -> None:
    answers = []
    for name, ask in (("asked", _ASK), ("unasked", {})):
        (tmp_path / name).mkdir()
        with _desk_at(tmp_path / name, strict=False) as desk:
            _set_epoch(desk, "5")
            answers.append(edit(desk, **ask))
    asked, unasked = answers
    assert unasked["ok"] is True
    assert "coordinator_epoch" not in unasked
    assert asked.pop("coordinator_epoch") == "5"
    assert set(asked) == set(unasked)


def test_a_refused_pre_edit_carries_no_number(strict_desk: _PlanDesk) -> None:
    reader, _writer = _stale_reader(strict_desk)
    stale = strict_desk.edit(reader, **_ASK)
    held = strict_desk.edit(_claimed(strict_desk.client), if_unheld=True, **_ASK)
    assert _denied(stale)
    assert held.get("ok") is not True, held
    assert "coordinator_epoch" not in {**stale, **held}


def test_a_pre_edit_of_a_file_its_session_handed_off_carries_no_number(desk: _PlanDesk) -> None:
    giver, successor = _claimed(desk.client), _claimed(desk.client)
    _hand_off(desk.client, giver, successor, _PATH)
    answer = desk.edit(giver, **_ASK)
    assert answer.get("ok") is not True, answer
    assert "coordinator_epoch" not in answer


def test_an_untracked_pre_edit_carries_no_number(desk: _PlanDesk) -> None:
    assert desk.post("/hooks/pre-edit", _sid(), path="src/main.py", **_ASK) == {"ok": True}


@_NOT_ASKED
def test_only_true_asks_a_pre_edit_for_the_number(sent: object, desk: _PlanDesk) -> None:
    assert desk.edit(_sid(), want_coordinator_epoch=sent) == {"ok": True}


def test_the_number_of_a_pre_edit_is_read_before_the_acquire(desk: _PlanDesk) -> None:
    """A number that rises during the acquire is not the one the grant was
    asked for under."""
    service = desk.coordinator.service
    acquire = service.write

    def acquire_then_a_raise(*args: object, **kwargs: object) -> object:
        granted = acquire(*args, **kwargs)
        _set_epoch(desk, "6")
        return granted

    service.write = acquire_then_a_raise
    assert desk.edit(_sid(), **_ASK)["coordinator_epoch"] == "5"
    assert desk.coordinator.registry.coordinator_epoch == "6"


# --- a store that cannot give the number --------------------------------------------


@pytest.mark.parametrize("route", ["/hooks/pre-read", "/hooks/pre-edit"])
def test_a_store_without_a_number_fails_the_request_that_asks_and_no_other(route: str, desk: _PlanDesk) -> None:
    """The failed request leaves nothing behind: no row, and no grant."""
    desk.coordinator.registry.current_epoch = _no_number
    answer = desk.post(route, _sid(), **_ASK)
    assert answer["ok"] is False
    assert answer["reason"].startswith("internal: "), answer
    assert _rows(desk) == (None, {})

    assert "coordinator_epoch" not in desk.post(route, _sid())
    artifact_id, states = _rows(desk)
    assert artifact_id is not None
    assert len(states) == 1


# --- a commit names it --------------------------------------------------------------

_COMMIT_ROUTES = {
    "/hooks/post-edit": "commit",
    "/hooks/post-edit-cas": "commit_cas",
    "/session/commit": "session_commit",
    "/session/commit_all": "session_commit_all",
    "/basis/commit": "commit_if_basis",
}
_EACH_COMMIT = pytest.mark.parametrize("route", _COMMIT_ROUTES)


def _commit_body(route: str, **fields: Any) -> dict:
    body = _degrade_body(("POST", route), _sid())
    if route == "/hooks/post-edit":
        body |= {"success": True, "content_hash": _bytes_hash(b"new")}
    if route == "/session/commit_all":
        body |= {"writes": [{"path": _PATH, "content": "new"}]}
    return {**body, **fields}


class _Commits:
    """Stands in for the service's commits. Keeps the claim each was given and
    refuses with ``refusal``."""

    def __init__(self, desk: _PlanDesk, refusal: CoherenceError | object) -> None:
        self.claims: list[EpochClaim] = []
        self._refusal = refusal
        for method in _COMMIT_ROUTES.values():
            setattr(desk.coordinator.service, method, self._commit)

    def _commit(self, *_args: object, epoch_claim: EpochClaim, **_kwargs: object) -> object:
        self.claims.append(epoch_claim)
        if isinstance(self._refusal, Exception):
            raise self._refusal
        return self._refusal


@_EACH_COMMIT
@pytest.mark.parametrize(
    "token", [None, 5, True, "", "x" * 65, ["5"], {"epoch": "5"}],
    ids=["null", "number", "true", "empty", "too long", "list", "object"],
)
def test_a_token_that_is_not_a_short_string_is_a_bad_request(route: str, token: object, desk: _PlanDesk) -> None:
    desk.read(_sid())
    commits = _Commits(desk, EpochRefused("epoch_stale"))
    status, answer = desk.client.post(route, _commit_body(route, epoch_token=token))
    assert (status, answer) == (400, {"error": "epoch_token must be a string of 1 to 64 characters"})
    assert commits.claims == []


@_EACH_COMMIT
@pytest.mark.parametrize("token", ["5", "epoch-0", "x" * 64, "٥"])
def test_a_commit_hands_on_the_token_as_it_came(route: str, token: str, desk: _PlanDesk) -> None:
    desk.read(_sid())
    commits = _Commits(desk, EpochRefused("epoch_stale"))
    status, _answer = desk.client.post(route, _commit_body(route, epoch_token=token))
    assert status == 200
    assert commits.claims == [EpochClaim(token, required=False)]


@_EACH_COMMIT
def test_a_commit_that_names_none_says_so(route: str, desk: _PlanDesk) -> None:
    desk.read(_sid())
    commits = _Commits(desk, EpochRefused("epoch_required"))
    status, _answer = desk.client.post(route, _commit_body(route))
    assert status == 200
    assert commits.claims == [EpochClaim(None, required=False)]


@_EACH_COMMIT
@pytest.mark.parametrize(("bind_host", "required"), [("127.0.0.1", False), ("localhost", False), ("192.0.2.5", True)])
def test_a_token_is_required_by_the_address_served_and_by_no_request(
    route: str, bind_host: str, required: bool, desk: _PlanDesk
) -> None:
    desk.read(_sid())
    desk.coordinator.bind_host = bind_host
    commits = _Commits(desk, EpochRefused("epoch_required"))
    for fields in ({}, {"epoch_token": "5"}):
        desk.client.post(route, _commit_body(route, **fields))
    assert commits.claims == [EpochClaim(None, required), EpochClaim("5", required)]

    commits.claims.clear()
    refuses_unknown_keys = route == "/basis/commit"
    for fields in ({}, {"epoch_token": "5"}):
        status, _answer = desk.client.post(route, _commit_body(route, epoch_required=not required, **fields))
        assert status == (400 if refuses_unknown_keys else 200)
    assert commits.claims == ([] if refuses_unknown_keys else [EpochClaim(None, required), EpochClaim("5", required)])


@_EACH_COMMIT
@pytest.mark.parametrize("bind_host", ["127.0.0.1", "192.0.2.5"])
@pytest.mark.parametrize("fields", [{}, {"epoch_token": "4"}, {"epoch_token": "never a number"}], ids=repr)
def test_no_commit_is_refused_over_the_number(route: str, bind_host: str, fields: dict, desk: _PlanDesk) -> None:
    """On a registry that does not compare it, a commit that names an old one,
    or none, lands, whatever address is served."""
    desk.coordinator.bind_host = bind_host
    who = _sid()
    desk.read(who)
    body = _commit_body(route, session_id=who, **fields)
    if route == "/hooks/post-edit":
        assert desk.edit(who)["ok"] is True
    if route == "/hooks/post-edit-cas":
        body["expected_version"] = 1
    if route.startswith("/session/"):
        status, begun = desk.client.post("/session/begin", {"session_id": who, "read_set": [_PATH]})
        assert status == 200, begun
        body["session_token"] = begun["session_token"]
    status, answer = desk.client.post(route, body)
    landed = answer.get("answer") == "proceed" if route == "/basis/commit" else answer.get("ok")
    assert (status, landed) == (200, True), answer
    registry = desk.coordinator.registry
    assert registry.get_artifact(registry.lookup_artifact_id_by_name(_PATH)).version == 2


def test_a_basis_check_takes_no_token(desk: _PlanDesk) -> None:
    body = {"session_id": _sid(), "basis": [{"path": _PATH, "version": 1}], "epoch_token": "5"}
    assert desk.client.post("/basis/check", body) == (400, {"error": "unknown field 'epoch_token'"})


# --- a commit refused over it ---------------------------------------------------------

_RAISED = {
    "epoch_stale": EpochRefused("epoch_stale", named_epoch="5", store_epoch="7"),
    "epoch_required": EpochRefused("epoch_required", store_epoch="7"),
    "cas_unissuable": CasUnissuable("ephemeral", "epoch"),
}
# What an answer says of the two numbers. A value the store never gave out is
# not repeated.
_NUMBERS = {
    "epoch_stale": {"epochs": {"named": "5", "store": "7"}},
    "epoch_required": {"epochs": {"named": None, "store": "7"}},
    "cas_unissuable": {},
}


@pytest.mark.parametrize("route", [route for route in _COMMIT_ROUTES if route != "/basis/commit"])
@pytest.mark.parametrize("reason", _RAISED)
def test_a_raised_refusal_is_answered_by_its_reason_and_the_two_numbers(
    route: str, reason: str, desk: _PlanDesk
) -> None:
    desk.read(_sid())
    _Commits(desk, _RAISED[reason])
    assert desk.client.post(route, _commit_body(route)) == (200, {"ok": False, "reason": reason, **_NUMBERS[reason]})


@pytest.mark.parametrize("reason", _RAISED)
def test_a_basis_commit_answers_a_raised_refusal_as_the_targets(reason: str, desk: _PlanDesk) -> None:
    """A definite refusal of the target, never an outcome that is not known."""
    desk.read(_sid())
    _Commits(desk, _RAISED[reason])
    status, answer = desk.client.post("/basis/commit", _commit_body("/basis/commit"))
    assert (status, answer) == (200, {
        "answer": "hold", "moved": [],
        "target": {"path": _PATH, "reason": reason, "current_version": 1, **_NUMBERS[reason]},
    })


@pytest.mark.parametrize("reason", _REASONS)
def test_an_answered_refusal_carries_its_reason_the_version_and_the_two_numbers(
    reason: str, desk: _PlanDesk
) -> None:
    desk.read(_sid())
    raised = _RAISED[reason]
    detail = ConflictDetail(reason, 1, named_epoch=raised.named_epoch, store_epoch=raised.store_epoch)
    told = {"reason": reason, "current_version": 1, **_NUMBERS[reason]}
    _Commits(desk, detail)
    for route in ("/hooks/post-edit-cas", "/session/commit"):
        assert desk.client.post(route, _commit_body(route)) == (200, {"ok": False, **told})
    artifact_id, _states = _rows(desk)
    _Commits(desk, MultiCommitConflict(per_artifact={artifact_id: detail}))
    assert desk.client.post("/session/commit_all", _commit_body("/session/commit_all")) == (200, {
        "ok": False, "reason": "conflict",
        "per_artifact": {_PATH: told},
    })


@pytest.mark.parametrize("reason", _RAISED)
def test_a_refused_post_edit_leaves_the_grant_it_came_under(reason: str, desk: _PlanDesk) -> None:
    writer = _sid()
    desk.edit(writer)
    _Commits(desk, _RAISED[reason])
    before = _rows(desk)
    assert MESIState.EXCLUSIVE in before[1].values()
    refused = desk.post("/hooks/post-edit", writer, success=True, content_hash=_bytes_hash(b"new"))
    assert refused == {"ok": False, "reason": reason, **_NUMBERS[reason]}
    assert _rows(desk) == before


@pytest.mark.parametrize("reason", _RAISED)
def test_a_refused_post_edit_leaves_the_preemption_notice(reason: str, desk: _PlanDesk) -> None:
    """The writer lost its grant to a peer, so a notice waits for it. The generic
    arm would use it up on an answer that is about something else."""
    writer, peer = _sid(), _sid()
    desk.edit(writer)
    desk.edit(peer)
    real = desk.coordinator.service.commit
    commits = _Commits(desk, _RAISED[reason])
    before = _rows(desk)
    refused = desk.post("/hooks/post-edit", writer, success=True, content_hash=_bytes_hash(b"new"))
    assert refused == {"ok": False, "reason": reason, **_NUMBERS[reason]}
    assert _rows(desk) == before
    assert len(commits.claims) == 1

    desk.coordinator.service.commit = real
    told = desk.post("/hooks/post-edit", writer, success=True, content_hash=_bytes_hash(b"new"))
    assert told["ok"] is False
    assert "preempted" in told["reason"], told
