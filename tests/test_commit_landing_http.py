# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A plain write refused while a peer's compare-and-swap commit is landing (#670).

A compare-and-swap commit is recorded before its bytes replace the file. The
three routes that take such a commit for a client that writes the bytes
afterwards -- ``/hooks/post-edit-cas``, ``/basis/commit`` (its target) and
``/session/commit_all`` (each member) -- look at the file before they commit,
and a win leaves a mark naming the committer and what the file looked like.

A pre-edit that sends ``on_commit_landing: "refuse"`` on a strict path looks
at the file again. While a mark is in force and the caller is not its
committer, it is refused with ``commit_landing``, and nothing changes. The mark
lifts when the file is replaced, when the version moves, or when the bound
passes; an admit that only the bound let through is counted, because it is the
one sign that a commit never landed. Any other value of the key, or none, is an
ordinary request, answered as before.

Bytes that have not landed are bytes the test never writes. Bytes that land
are written the way every volume compare-and-swap writes them: a staged file
renamed over the target.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

import ccs.adapters.claude_code.coordinator_server as server_module
import ccs.core.commit_landing as commit_landing_module
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer, session_to_agent_id
from ccs.core.states import MESIState
from tests.protocol_corpus.harness import normalize_response
from tests.test_claude_code_coordinator_server import (
    _DEGRADE_DEADLINE_SEC,
    _await_abandoned_body_settled,
    _Background,
    _bytes_hash,
    _claimed,
    _Client,
    _DelayedCall,
    _hand_off,
    _Session,
)

_PLAN = "plan.md"
_TASK = "task.md"
_NESTED = "sub/plan.md"
#: Tracked by default and left out of strict mode.
_WARN_ONLY = "spec.md"
_STRICT = (_PLAN, _TASK, _NESTED)
_V1 = b"v1\n"
_V2 = b"v2\n"
#: FROZEN: the documented bound, in whole seconds.
_BOUND_SEC = 60
_REFUSALS = "pre_edit_commit_landing_refusals_total"
_EXPIRED_ADMITS = "commit_landing_expired_admits_total"
#: How long a test waits for a request it expects the watchdog to answer.
_ANSWER_BOUND_SEC = 2.0
#: FROZEN: the notice an admitted pre-edit carries when the file on disk no
#: longer holds the recorded version's bytes, for ``plan.md`` at version 2.
_OUT_OF_BAND_NOTICE_V2 = (
    "⚠ plan.md on disk differs from v2, the last content committed "
    "through the coordinator, and no session committed the change: it was "
    "made outside the coordinator. Read plan.md before relying on it, and do "
    "not write it from an earlier read; that write would replace the change."
)

_ROOT_IGNORES_PERMISSIONS = sys.platform == "win32" or os.geteuid() == 0


@dataclass(frozen=True)
class _Desk:
    """A coordinator with ``plan.md``, ``task.md`` and ``sub/plan.md`` in
    strict mode and ``spec.md`` tracked in warn mode, each holding ``v1``."""

    coordinator: CoordinatorHTTPServer
    client: _Client

    @property
    def root(self) -> Path:
        return self.coordinator.coordinator_root

    def post(self, route: str, who: _Session, **fields: Any) -> dict:
        status, answer = self.client.post(
            route, {"session_id": who.sid, **fields}, principal=who.principal)
        assert status == 200, answer
        return answer


@contextmanager
def _desk_at(root: Path) -> Iterator[_Desk]:
    coherence = root / ".coherence"
    coherence.mkdir(parents=True)
    (coherence / "strict_mode.yaml").write_text("".join(f"- {path}\n" for path in _STRICT))
    for rel in (*_STRICT, _WARN_ONLY):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_bytes(_V1)
    server = CoordinatorHTTPServer(root, port=0, instance_id="commit-landing")
    server.serve_in_thread()
    try:
        secret = load_secret(server.coordinator_root)
        assert secret is not None
        yield _Desk(server, _Client("127.0.0.1", server.port, secret))
    finally:
        server.shutdown()


@pytest.fixture
def desk(tmp_path: Path) -> Iterator[_Desk]:
    with _desk_at(tmp_path) as live:
        yield live


def _read(desk: _Desk, who: _Session, path: str = _PLAN, **fields: Any) -> int:
    """``who`` reads ``path`` as it is on disk; the version the read reports."""
    answer = desk.post(
        "/hooks/pre-read", who, path=path,
        content_hash=_bytes_hash((desk.root / path).read_bytes()), **fields)
    version = answer.get("version")
    if not isinstance(version, int):
        version = answer["summary"]["current_version"]
    return version


def _cas(desk: _Desk, who: _Session, path: str = _PLAN, data: bytes = _V2) -> int:
    """``who`` reads ``path`` and compare-and-swaps ``data`` over it at that
    version. The commit is recorded; its bytes are not written. Returns the
    committed version."""
    expected = _read(desk, who, path)
    answer = desk.post(
        "/hooks/post-edit-cas", who, path=path, expected_version=expected,
        content_hash=_bytes_hash(data))
    assert answer.get("ok") is True, answer
    return answer["version"]


def _land(desk: _Desk, path: str = _PLAN, data: bytes = _V2) -> None:
    """The commit's bytes reach the file: a staged file renamed over it."""
    target = desk.root / path
    staged = target.with_name(f".{target.name}.staged")
    staged.write_bytes(data)
    os.replace(staged, target)


def _edit(desk: _Desk, who: _Session, path: str = _PLAN, **fields: Any) -> dict:
    """``who``'s pre-edit of ``path`` asking to be refused inside a landing window."""
    return desk.post("/hooks/pre-edit", who, path=path, on_commit_landing="refuse", **fields)


def _plain_edit(desk: _Desk, who: _Session, path: str = _PLAN, **fields: Any) -> dict:
    return desk.post("/hooks/pre-edit", who, path=path, **fields)


def _refusal(version: int) -> dict:
    """A refusal's keys, less its ``expires_in_sec``."""
    return {"ok": False, "reason": "commit_landing", "committed_version": version}


def _refused(answer: dict) -> dict:
    """``answer`` less its ``expires_in_sec``, which must be a whole number of
    seconds inside the bound."""
    expires = answer.get("expires_in_sec")
    assert type(expires) is int and 0 < expires <= _BOUND_SEC, answer
    return {key: value for key, value in answer.items() if key != "expires_in_sec"}


def _counter(desk: _Desk, name: str) -> int:
    return desk.coordinator.counters_snapshot()[name]


def _rows(desk: _Desk, path: str = _PLAN) -> dict:
    artifact_id = desk.coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None, f"{path} was never registered"
    return desk.coordinator.registry.get_state_map(artifact_id)


def _state(desk: _Desk, who: _Session, path: str = _PLAN) -> MESIState | None:
    return _rows(desk, path).get(session_to_agent_id(who.sid))


def _shorten_the_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every mark set so far is older than the bound from here on."""
    monkeypatch.setattr(commit_landing_module, "COMMIT_LANDING_TTL_SEC", 0.0)


# --- refused inside the window, admitted outside it --------------------------


def test_a_guarded_pre_edit_inside_a_peers_landing_window_is_refused_and_changes_nothing(
    desk: _Desk,
) -> None:
    """After A's compare-and-swap win, whose bytes have not reached the file,
    B's guarded pre-edit is refused naming the version A committed. B takes no
    grant, A keeps its row, the file is untouched, and one refusal is counted.

    Prevents #248's lost write: B's bytes would land first and A's rename would
    then replace them, with both writers told they succeeded."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    version = _cas(desk, a)
    rows_before = _rows(desk)
    refusals_before = _counter(desk, _REFUSALS)

    answer = _edit(desk, b)

    assert _refused(answer) == _refusal(version)
    assert _rows(desk) == rows_before
    assert _state(desk, b) is None
    assert (desk.root / _PLAN).read_bytes() == _V1
    assert _counter(desk, _REFUSALS) == refusals_before + 1


def test_the_committers_own_guarded_pre_edit_is_admitted(desk: _Desk) -> None:
    """The committer is never refused by its own commit, so the plain write
    that heals a commit whose bytes never landed stays open to it."""
    a = _claimed(desk.client)
    _cas(desk, a)
    refusals_before = _counter(desk, _REFUSALS)

    answer = _edit(desk, a)

    assert answer.get("ok") is True, answer
    assert _state(desk, a) == MESIState.EXCLUSIVE
    assert _counter(desk, _REFUSALS) == refusals_before


def test_once_the_bytes_land_a_guarded_pre_edit_is_admitted(desk: _Desk) -> None:
    """B is refused while A's bytes are on their way and admitted once they
    replaced the file, with no out-of-band notice: disk holds what A committed.

    Prevents a refusal that outlives the window it guards."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    version = _cas(desk, a)
    assert _refused(_edit(desk, b)) == _refusal(version)

    _land(desk)
    answer = _edit(desk, b)

    assert answer == {"ok": True}
    assert _state(desk, b) == MESIState.EXCLUSIVE


def test_a_basis_commit_win_refuses_a_guarded_pre_edit(desk: _Desk) -> None:
    """A ``/basis/commit`` win on its target marks the target as a
    compare-and-swap win does."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    read = _read(desk, a)
    member = {"path": _PLAN, "version": read}
    won = desk.post(
        "/basis/commit", a, basis=[member], target=member, content_hash=_bytes_hash(_V2))
    assert won.get("answer") == "proceed", won

    assert _refused(_edit(desk, b)) == _refusal(won["committed"]["version"])


@pytest.mark.parametrize("member", [_PLAN, _TASK])
def test_a_commit_all_win_refuses_a_guarded_pre_edit_on_each_member(
    desk: _Desk, member: str,
) -> None:
    """A ``/session/commit_all`` win marks every member, whichever one a
    plain writer then reaches."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    begun = desk.post("/session/begin", a, read_set=[_PLAN, _TASK])
    won = desk.post(
        "/session/commit_all", a, session_token=begun["session_token"],
        writes=[{"path": _PLAN, "content": "plan-v2"}, {"path": _TASK, "content": "task-v2"}])
    assert won.get("ok") is True, won

    assert _refused(_edit(desk, b, member)) == _refusal(won["versions"][member])


def test_a_guarded_pre_edit_on_a_warn_mode_path_is_never_refused(desk: _Desk) -> None:
    """The guard is a strict-mode refusal: on a tracked path left in warn
    mode, B's guarded pre-edit after A's unlanded win is admitted as before."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a, _WARN_ONLY)

    answer = _edit(desk, b, _WARN_ONLY)

    assert answer.get("ok") is True, answer
    assert _counter(desk, _REFUSALS) == 0


def test_a_key_named_compare_and_swap_leaves_no_mark(desk: _Desk) -> None:
    """A key names no workspace file, so a win on one marks nothing, and a
    guarded pre-edit of the same key is admitted."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    _read(desk, a, _PLAN, name_kind="key")
    won = desk.post(
        "/hooks/post-edit-cas", a, path=_PLAN, name_kind="key", expected_version=1,
        content_hash=_bytes_hash(_V2))
    assert won.get("ok") is True, won

    answer = _edit(desk, b, _PLAN, name_kind="key")

    assert answer.get("ok") is True, answer


# --- requests that do not opt in -----------------------------------------------


def _unguarded_answer_after_an_unlanded_win() -> dict:
    """FROZEN: what an ordinary pre-edit of ``plan.md`` is answered after a
    peer's compare-and-swap to version 2 whose bytes have not landed: admitted,
    with the out-of-band notice and key, since disk still holds version 1."""
    return {
        "ok": True,
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": _OUT_OF_BAND_NOTICE_V2,
        },
        "disk_differs": True,
    }


def test_a_pre_edit_without_the_key_is_answered_as_before(desk: _Desk) -> None:
    """A pre-edit that does not send the key, after the same win, is admitted
    with the answer it always had, the out-of-band notice included."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a)

    answer = _plain_edit(desk, b)

    assert answer == _unguarded_answer_after_an_unlanded_win()
    assert _state(desk, b) == MESIState.EXCLUSIVE
    assert _counter(desk, _REFUSALS) == 0


@pytest.mark.parametrize(
    "value", ["warn", "Refuse", "refuse ", "", True, 1, None, ["refuse"], {"refuse": True}],
    ids=["warn", "capitalised", "trailing-space", "empty", "true", "one", "null", "list", "object"],
)
def test_any_other_value_of_the_key_is_an_ordinary_request(desk: _Desk, value: object) -> None:
    """Only the exact string ``"refuse"`` opts in. Any other value, a warn
    mode included, gets the ordinary answer.

    Prevents a client that sent something else being refused for it."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a)

    answer = _plain_edit(desk, b, on_commit_landing=value)

    assert answer == _unguarded_answer_after_an_unlanded_win()
    assert _counter(desk, _REFUSALS) == 0


#: Fixed, unclaimed sessions, so two coordinators name them alike.
_ALICE, _BOB, _CAROL = (
    _Session(sid, None)  # type: ignore[arg-type]
    for sid in (
        "6f1d6a3e-2b9c-4e51-9d7a-0c3b8e5f4a21",
        "0b7e2c94-5d1f-4a86-b3e0-9f6c2d1a8e57",
        "c4a9e1d2-7b3f-4c58-a6e0-2d9f1b8c7e43",
    )
)
#: The wall-clock values an answer carries; every other byte is compared.
_WALL_CLOCK_KEYS = frozenset({
    "holder_acquired_at_unix_ts", "last_writer_at_unix_ts", "warning_generated_at_unix_ts",
})


def _plain_history(desk: _Desk, guard: dict) -> list[dict]:
    """Writes of ``plan.md`` that are all plain, each pre-edit carrying
    ``guard``: Alice edits and commits, Bob reads and then edits over her,
    Alice's stale edit, an edit made outside the coordinator, Carol's edit."""
    answers = [desk.post("/hooks/pre-read", _ALICE, path=_PLAN, content_hash=_bytes_hash(_V1))]
    answers.append(_plain_edit(desk, _ALICE, **guard))
    (desk.root / _PLAN).write_bytes(_V2)
    answers.append(desk.post(
        "/hooks/post-edit", _ALICE, path=_PLAN, content_hash=_bytes_hash(_V2), success=True))
    answers.append(desk.post("/hooks/pre-read", _BOB, path=_PLAN, content_hash=_bytes_hash(_V2)))
    answers.append(_plain_edit(desk, _BOB, **guard))
    (desk.root / _PLAN).write_bytes(b"v3\n")
    answers.append(desk.post(
        "/hooks/post-edit", _BOB, path=_PLAN, content_hash=_bytes_hash(b"v3\n"), success=True))
    answers.append(_plain_edit(desk, _ALICE, **guard))
    (desk.root / _PLAN).write_bytes(b"edited outside\n")
    answers.append(_plain_edit(desk, _CAROL, **guard))
    return answers


def test_a_file_only_ever_written_plainly_gets_the_same_answers_with_and_without_the_key(
    tmp_path: Path,
) -> None:
    """Two coordinators run the same plain-write history of one file, one
    with every pre-edit guarded: every answer matches, wall clocks aside, a
    collision warning, a strict deny and an out-of-band notice among them.

    Prevents the key changing anything on a file no compare-and-swap touched."""
    with _desk_at(tmp_path / "guarded") as guarded, _desk_at(tmp_path / "plain") as plain:
        with_key = _plain_history(guarded, {"on_commit_landing": "refuse"})
        without_key = _plain_history(plain, {})

    edits = [with_key[1], with_key[4], with_key[6], with_key[7]]
    assert edits[1].get("collision") is not None, edits[1]
    assert edits[2]["hookSpecificOutput"]["permissionDecision"] == "deny", edits[2]
    assert edits[3].get("disk_differs") is True, edits[3]
    assert [normalize_response(a, ignore_keys=_WALL_CLOCK_KEYS) for a in with_key] == [
        normalize_response(a, ignore_keys=_WALL_CLOCK_KEYS) for a in without_key]


# --- what is counted, and when -------------------------------------------------


def test_each_refusal_is_counted_once(desk: _Desk) -> None:
    """Two refusals count two; the committer's admit and an admit after
    landing count none."""
    a, b, c = _claimed(desk.client), _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a)
    before = _counter(desk, _REFUSALS)

    assert _edit(desk, b).get("reason") == "commit_landing"
    assert _edit(desk, c).get("reason") == "commit_landing"
    assert _counter(desk, _REFUSALS) == before + 2
    assert _edit(desk, a).get("ok") is True
    _land(desk)
    assert _edit(desk, b).get("ok") is True
    assert _counter(desk, _REFUSALS) == before + 2


def test_a_refusal_the_watchdog_abandoned_during_its_last_read_is_not_counted(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refusal counts only once its body made its last registry read, the
    transfer-record lookup. When the deadline passes during that read, the
    late body stops before counting and ends as a late abort, not as a late
    completion that would report a grant nobody was told about."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a)
    coordinator = desk.coordinator
    held = _DelayedCall(monkeypatch, server_module, "_read_handoff", lambda *_: True)
    monkeypatch.setattr(server_module, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    aborts = coordinator._watchdog_late_aborts_total
    completions = coordinator._watchdog_late_completion_total
    refusals_before = _counter(desk, _REFUSALS)

    request = _Background(desk.client, "/hooks/pre-edit", {
        "session_id": b.sid, "path": _PLAN, "on_commit_landing": "refuse"}, b.principal)
    answered = request.answered_within(_ANSWER_BOUND_SEC)
    assert held.entered.is_set(), "the refusal never reached its transfer-record read"
    held.release()
    status, answer = request.result()

    assert answered and status == 200 and answer.get("degraded") is True, answer
    _await_abandoned_body_settled(coordinator, aborts_before=aborts, completions_before=completions)
    assert coordinator._watchdog_late_aborts_total == aborts + 1
    assert coordinator._watchdog_late_completion_total == completions
    assert _counter(desk, _REFUSALS) == refusals_before


def test_a_refusal_on_a_path_with_a_transfer_record_reads_the_record_once(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a path whose handoff completed, a bystander's refusal carries the
    ``handoff`` key and reads the record exactly once: the refusal attaches
    it, and the route's wrapper leaves the body alone.

    Prevents a second read after the refusal queued its count, which a
    deadline passing during it would turn into a late completion."""
    giver, successor, bystander = (_claimed(desk.client) for _ in range(3))
    _hand_off(desk.client, giver, successor, _PLAN)
    version = _cas(desk, successor)
    reads: list[str] = []
    real_read = server_module._read_handoff

    def counted(server: Any, path: str) -> Any:
        reads.append(path)
        return real_read(server, path)

    monkeypatch.setattr(server_module, "_read_handoff", counted)
    answer = _edit(desk, bystander)

    assert list(answer)[-1] == "handoff", answer
    assert _refused({k: v for k, v in answer.items() if k != "handoff"}) == _refusal(version)
    assert reads == [_PLAN]


# --- a commit whose bytes never land -------------------------------------------


def test_an_abandoned_commit_answer_keeps_the_mark_until_the_bound(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A's compare-and-swap wins, and the deadline passes before its answer is
    sent, so A is told ``commit_unconfirmed`` and never writes the bytes. B is
    refused; A's own guarded pre-edit is admitted at once; past the bound, B is
    admitted and the admit is counted.

    Prevents the commit no client will land blocking other writers' heal for
    longer than the bound, or blocking the committer's at all."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    expected = _read(desk, a)
    coordinator = desk.coordinator
    with monkeypatch.context() as patch:
        held = _DelayedCall(patch, coordinator, "increment_intra_task_acquire_release", lambda: True)
        patch.setattr(server_module, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
        completions = coordinator._watchdog_late_completion_total
        commit = _Background(desk.client, "/hooks/post-edit-cas", {
            "session_id": a.sid, "path": _PLAN, "expected_version": expected,
            "content_hash": _bytes_hash(_V2)}, a.principal)
        answered = commit.answered_within(_ANSWER_BOUND_SEC)
        assert held.entered.is_set(), "the commit never got past its win"
        held.release()
        status, unconfirmed = commit.result()
        assert answered and status == 200, unconfirmed
        assert unconfirmed.get("reason") == "commit_unconfirmed", unconfirmed
        _await_abandoned_body_settled(
            coordinator, aborts_before=coordinator._watchdog_late_aborts_total,
            completions_before=completions)
    expired_before = _counter(desk, _EXPIRED_ADMITS)

    assert _refused(_edit(desk, b)) == _refusal(expected + 1)
    assert _edit(desk, a).get("ok") is True
    _shorten_the_bound(monkeypatch)
    admitted = _edit(desk, b)

    assert admitted.get("ok") is True, admitted
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before + 1


def test_past_the_bound_a_guarded_pre_edit_is_admitted_and_counted_once(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B is refused inside the bound. Once the bound passes it is admitted,
    and that admit -- the one sign that a commit never landed -- is counted
    once: the lifted mark is gone, so the next admit counts nothing."""
    a, b, c = _claimed(desk.client), _claimed(desk.client), _claimed(desk.client)
    version = _cas(desk, a)
    assert _refused(_edit(desk, b)) == _refusal(version)
    expired_before = _counter(desk, _EXPIRED_ADMITS)

    _shorten_the_bound(monkeypatch)
    assert _edit(desk, b).get("ok") is True
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before + 1
    assert _edit(desk, c).get("ok") is True
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before + 1


def test_a_guarded_pre_edit_refused_as_another_holders_leaves_the_expired_admit_to_count(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Past the bound, B's acquire-or-fail pre-edit is refused because C holds
    the file. That refusal changes nothing, so B's next guarded pre-edit, the
    first admit past the bound, is the one counted.

    Prevents a refusal from using up the one sign that a commit never landed."""
    a, b, c = _claimed(desk.client), _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a)
    # An ordinary pre-edit, which no mark refuses, gives C the file.
    assert _plain_edit(desk, c).get("ok") is True
    _shorten_the_bound(monkeypatch)
    expired_before = _counter(desk, _EXPIRED_ADMITS)

    held = _edit(desk, b, if_unheld=True)
    assert held.get("reason") == "other_holder", held
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before
    admitted = _edit(desk, b)

    assert admitted.get("ok") is True, admitted
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before + 1


def test_an_expired_admit_the_watchdog_abandoned_is_a_late_completion_and_not_counted(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A guarded pre-edit admitted past the bound, whose deadline passes after
    its grant landed, is reported as the late completion it is, and the
    admit is not counted: the caller was answered without it.

    Prevents the count's bookkeeping hiding a grant the caller was not told
    about from the watchdog's late-completion report."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    _cas(desk, a)
    _shorten_the_bound(monkeypatch)
    coordinator = desk.coordinator
    held = _DelayedCall(monkeypatch, server_module, "_read_handoff", lambda *_: True)
    monkeypatch.setattr(server_module, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    aborts = coordinator._watchdog_late_aborts_total
    completions = coordinator._watchdog_late_completion_total
    expired_before = _counter(desk, _EXPIRED_ADMITS)

    request = _Background(desk.client, "/hooks/pre-edit", {
        "session_id": b.sid, "path": _PLAN, "on_commit_landing": "refuse"}, b.principal)
    answered = request.answered_within(_ANSWER_BOUND_SEC)
    assert held.entered.is_set(), "the admit never reached its transfer-record read"
    held.release()
    status, answer = request.result()

    assert answered and status == 200 and answer.get("degraded") is True, answer
    _await_abandoned_body_settled(coordinator, aborts_before=aborts, completions_before=completions)
    assert coordinator._watchdog_late_completion_total == completions + 1
    assert coordinator._watchdog_late_aborts_total == aborts
    assert _state(desk, b) == MESIState.EXCLUSIVE
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before


# --- a file the coordinator cannot look at -------------------------------------


@contextmanager
def _unsearchable(directory: Path) -> Iterator[None]:
    """``directory`` with every permission removed, so nothing inside it can be
    looked up, then restored."""
    mode = directory.stat().st_mode
    directory.chmod(0)
    try:
        yield
    finally:
        directory.chmod(mode)


@pytest.mark.skipif(_ROOT_IGNORES_PERMISSIONS, reason="needs permissions that apply to this user")
def test_a_committer_that_cannot_look_at_its_file_guards_it_until_the_bound(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    """When the file a compare-and-swap names cannot be looked at, the win
    still lands and marks the file, and a warning says so. With nothing to
    compare a later look against, a guarded pre-edit is refused even once the
    bytes landed, until the bound; the admit past it is counted.

    Prevents a coordinator that cannot see a file its clients still write
    from reopening the lost write with no mark and no visible trace."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    expected = _read(desk, a, _NESTED)
    with caplog.at_level("WARNING", logger=server_module.__name__):
        with _unsearchable(desk.root / "sub"):
            won = desk.post(
                "/hooks/post-edit-cas", a, path=_NESTED, expected_version=expected,
                content_hash=_bytes_hash(_V2))
    assert won == {"ok": True, "version": expected + 1}
    _land(desk, _NESTED)

    refused = _edit(desk, b, _NESTED)
    expired_before = _counter(desk, _EXPIRED_ADMITS)
    _shorten_the_bound(monkeypatch)
    admitted = _edit(desk, b, _NESTED)

    assert [record.levelname for record in caplog.records if _NESTED in record.getMessage()] == ["WARNING"]
    assert _refused(refused) == _refusal(expected + 1)
    assert admitted.get("ok") is True, admitted
    assert _counter(desk, _EXPIRED_ADMITS) == expired_before + 1


@pytest.mark.skipif(_ROOT_IGNORES_PERMISSIONS, reason="needs permissions that apply to this user")
def test_a_writer_that_cannot_look_at_its_file_is_refused_even_after_landing(desk: _Desk) -> None:
    """A guarded writer whose look at the file fails cannot show the commit
    landed, so it is refused while the mark is in force, even once the bytes
    are there; with the file visible again it is admitted."""
    a, b = _claimed(desk.client), _claimed(desk.client)
    version = _cas(desk, a, _NESTED)
    _land(desk, _NESTED)

    with _unsearchable(desk.root / "sub"):
        refused = _edit(desk, b, _NESTED)
    admitted = _edit(desk, b, _NESTED)

    assert _refused(refused) == _refusal(version)
    assert admitted.get("ok") is True, admitted

