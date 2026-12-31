# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The parts of the commit fence test, on one machine and without a database:
how a process is stopped and let go on, how the epoch is advanced, and
how a round is judged."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from dataclasses import asdict, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from ccs.core.exceptions import CoherenceError, CommitUnconfirmed, CoordinatorFailed
from tests.two_host import _agent, _fence, test_commit_fence
from tests.two_host._fence import HELD, LANDED, RECLAIMED, Grant, Outcome, Reading, Sent
from tests.two_host._hosts import Agent, Hidden, Host, HostFailed
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, SEED, Refuted, Verdict
from tests.two_host._run import Run
from tests.two_host._samples import ADVANCED, ADVANCED_CONTROL, STOPPED, STOPPED_CONTROL, with_commits
from tests.two_host._setup import Store

on_linux = pytest.mark.skipif(sys.platform != "linux", reason="reads a process's state from /proc (Linux)")


def _soon(is_true: Callable[[], bool], within: float = 15) -> bool:
    until = time.monotonic() + within
    while not is_true() and time.monotonic() < until:
        time.sleep(0.01)
    return is_true()


@pytest.fixture
def here(tmp_path: Path) -> Host:
    """This machine as a host."""
    return Host("host-b", tmp_path / "agents.log", python=sys.executable, folder=str(tmp_path))


# --- stopping a process, and letting it go on -------------------------------------------


@pytest.fixture
def writer(here: Host) -> Iterator[Agent]:
    """An agent that answers without a coordinator: it is only ever asked how many requests it sent."""
    agent = Agent(here, "drive", address="127.0.0.1", port=9, secret="none")
    try:
        yield agent
    finally:
        os.kill(agent.hello["pid"], signal.SIGCONT)
        agent.close()


def _state(agent: Agent) -> str:
    return _agent.process_state(agent.hello["pid"])[0]


def _stopper(here: Host, writer: Agent, **more: Any) -> Agent:
    return Agent(here, "park", pid=writer.hello["pid"], started=writer.hello["started"], **more)


@on_linux
def test_a_stopped_agent_is_silent_and_then_answers_everything_as_the_same_process(here: Host, writer: Agent) -> None:
    stopper = _stopper(here, writer)
    assert stopper.ask("stop") == {"state": "T"}
    for _ in range(3):
        writer.send(do="requests")
    time.sleep(0.3)
    assert (writer.unread(), _state(writer)) == (0, "T")

    assert stopper.ask("resume") == {"was": "T"}
    assert [writer.answer(5) for _ in range(3)] == [{"requests": 0}] * 3
    assert _agent.process_state(writer.hello["pid"])[1] == writer.hello["started"] != ""
    assert stopper.ask("resume")["was"] not in ("T", ""), "a process that runs reads as stopped or gone"
    stopper.close()


@on_linux
def test_only_the_process_with_the_named_start_time_is_signalled(here: Host, writer: Agent) -> None:
    for started in ("1", ""):
        stopper = Agent(here, "park", pid=writer.hello["pid"], started=started)
        assert stopper.ask("stop") == {"state": ""}
        assert writer.ask("requests") == {"requests": 0}
        os.kill(writer.hello["pid"], signal.SIGSTOP)
        assert _soon(lambda: _state(writer) == "T")
        assert stopper.ask("resume") == {"was": ""}
        stopper.close()
        assert _state(writer) == "T", "it let another process go on"
        os.kill(writer.hello["pid"], signal.SIGCONT)


@on_linux
@pytest.mark.parametrize("ending", ["its input ends", "SIGTERM", "time is up"])
def test_a_stopped_agent_goes_on_when_the_one_that_stopped_it_ends(ending: str, here: Host, writer: Agent) -> None:
    stopper = _stopper(here, writer, **({"limit": 0.5} if ending == "time is up" else {}))
    assert stopper.ask("stop") == {"state": "T"}
    if ending == "its input ends":
        stopper._process.stdin.close()
    elif ending == "SIGTERM":
        stopper._process.terminate()
    assert _soon(lambda: _state(writer) not in ("T", ""))
    assert writer.ask("requests") == {"requests": 0}
    stopper.close()


@on_linux
def test_a_stopped_agent_goes_on_when_nobody_reads_the_answers_of_the_one_that_stopped_it(writer: Agent) -> None:
    """What a lost link can leave: the question has arrived, its input is still
    open, and the answer has nowhere to go."""
    command = [sys.executable, "-I", "-B", _agent.__file__]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as stopper:
        first = {"role": "park", "pid": writer.hello["pid"], "started": writer.hello["started"]}
        stopper.stdin.write(json.dumps(first).encode() + b"\n")
        stopper.stdin.flush()
        assert stopper.stdout.readline()
        stopper.stdout.close()
        stopper.stdin.write(b'{"do": "stop"}\n')
        stopper.stdin.flush()
        assert stopper.wait(15) != 0
        assert _soon(lambda: _state(writer) not in ("T", ""))
    assert writer.ask("requests") == {"requests": 0}


# --- a commit whose answer is lost ------------------------------------------------------


@pytest.mark.parametrize("fault", ["nobody listens", "HTTP 500"])
def test_a_request_without_an_answer_still_says_which_epoch_it_named(
    fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It may have landed. Then the store shows it, and the round must go on until that is read."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    writer = _agent.Drive({"address": "127.0.0.1", "port": 9, "secret": "none"})
    writer._epochs["plan.md"] = str(EPOCH)
    if fault == "HTTP 500":
        broken = urllib.error.HTTPError("http://127.0.0.1:9", 500, "no", None, None)
        monkeypatch.setattr("ccs.cli._coherence_client.post", Mock(side_effect=broken))

    asked = {"path": "plan.md", "hash": "late", "expected": 1}
    assert [getattr(writer, do)(asked) for do in ("finish", "commit")] == [{"answer": {}, "sent": str(EPOCH)}] * 2
    assert writer.beat(asked) == {"answer": {}}


@pytest.mark.parametrize("kind", [CommitUnconfirmed, CoordinatorFailed, CoherenceError])
def test_a_client_that_was_not_told_is_no_answer_and_its_file_is_still_read(
    kind: type[CoherenceError], tmp_path: Path
) -> None:
    """Whether its commit got no answer, or the read that it makes first failed."""
    client = _agent.Volume.__new__(_agent.Volume)
    client._root, client._calls, client._volume = tmp_path, 0, Mock(write_cas_at=Mock(side_effect=kind("no answer")))
    (tmp_path / "plan.md").write_text(SEED)

    assert client.commit({"path": "plan.md", "expected": 1, "body": "late"}) == {"answer": {}, "body": SEED}


# --- advancing the epoch as an operator does --------------------------------------------


def test_an_advance_runs_the_shipped_command_of_the_runs_own_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """The hosts have no installed package, so the command must come from the
    tree. What it prints holds the store's address, and this role's output is
    its answers."""
    command = tmp_path / "tree" / "src" / "ccs" / "cli" / "coherence_coordinator.py"
    command.parent.mkdir(parents=True)
    for package in (command.parent, command.parent.parent):
        (package / "__init__.py").touch()
    command.write_text(
        "import json, os, sys\n"
        "print('the store is at 192.0.2.7')\n"
        "print('a complaint', file=sys.stderr)\n"
        f"open({str(tmp_path / 'called')!r}, 'w').write(json.dumps([sys.argv[1:], sys.stdin.read(), os.environ['KEPT']]))\n"
        "sys.exit(3)\n"
    )
    monkeypatch.setattr(_agent, "TREE", tmp_path / "tree")
    monkeypatch.setenv("KEPT", "the store's settings")
    serve = object.__new__(_agent.Serve)
    serve._root = tmp_path / "root"

    assert serve.advance({"reason": "a round"}) == {"exit": 3}

    asked = ["--root", str(tmp_path / "root"), "--advance-epoch", "--reason", "a round"]
    assert json.loads((tmp_path / "called").read_text()) == [asked, "", "the store's settings"]
    assert capfd.readouterr() == ("", "a complaint\n")


# --- what a commit's answer and two readings of the store say ---------------------------

EPOCH = 1_800_000_000
LOST = Reading(1, _fence.content_hash(SEED), 1, [["INVALID", 0, "reclaim_heartbeat"]], {}, EPOCH, [], 100.0)


def _outcome(answer: dict[str, Any], end: Reading = LOST, sent: str | None = str(EPOCH)) -> Outcome:
    """On the ordinary route, unless the answer names a version."""
    checked = "version" in answer or "current_version" in answer
    return _fence.outcome(Sent("late", EPOCH, checked), {"answer": answer, "sent": sent}, (LOST, end))


def test_a_refusal_after_a_reclaim_is_read_with_the_stores_own_numbers() -> None:
    pair = {"captured_generation": 0, "owner_generation": 1}
    prose = {"ok": False, "reason": "commit_not_allowed: your M/E grant on plan.md was reclaimed", "reclaimed": True}
    fenced = {"ok": False, "reason": "stale_read_generation", "current_version": 1}
    counted = LOST._replace(refusals={"stale_read_generation": 1})

    assert _outcome({**prose, **pair}) == _fence.NO_LONGER_HELD
    assert _outcome({**fenced, **pair}, counted) == _fence.OLD_GENERATION
    assert _outcome(fenced, counted).numbers == {"current_version": True}
    assert _outcome({**fenced, **pair, "owner_generation": 0}, counted).numbers["owner_generation"] is False


def test_an_old_epoch_is_read_with_the_number_before_and_the_number_after() -> None:
    end = LOST._replace(epoch=EPOCH + 1, refusals={"epoch_stale": 1})
    refused = {"ok": False, "reason": "epoch_stale", "epochs": {"named": str(EPOCH), "store": str(EPOCH + 1)}}

    assert _outcome(refused, end) == _fence.OLD_EPOCH
    assert _outcome({**refused, "current_version": 1}, end) == _fence.OLD_EPOCH_CHECKED
    assert _outcome({"ok": False, "reason": "epoch_stale", "current_version": 1}, end) == _fence.OLD_EPOCH_CLIENT
    assert _outcome({**refused, "epochs": {"named": str(EPOCH + 1), "store": str(EPOCH + 1)}}, end) != _fence.OLD_EPOCH
    assert [_outcome(refused, end, sent).named for sent in (str(EPOCH), str(EPOCH + 1), None)] == ["as read", "other", "none"]


def test_what_landed_is_what_the_store_holds() -> None:
    end = LOST._replace(version=2, content=_fence.content_hash("late"))
    assert _outcome({"ok": True}, end) == LANDED
    assert _outcome({"ok": True, "version": 2}, end) == _fence.LANDED_CHECKED
    assert _outcome({"ok": True, "version": 3}, end).numbers == {"version": False}
    assert (_outcome({"ok": True}).version, _outcome({"ok": True}).content) == (0, "before")
    assert _outcome({"ok": True}, LOST._replace(content="another")).content == "other"


def test_a_refused_commit_must_leave_the_grant_as_it_was() -> None:
    refused = {"ok": False, "reason": "epoch_stale"}
    assert _outcome(refused).claims_kept
    assert not _outcome(refused, LOST._replace(claims=[["EXCLUSIVE", 1, "reclaim_heartbeat"]])).claims_kept
    assert not _outcome(refused, LOST._replace(claims=[*LOST.claims, ["EXCLUSIVE", 1, None]])).claims_kept
    # One that lands ends the grant it was made under.
    landed = LOST._replace(version=2, content=_fence.content_hash("late"), claims=[["SHARED", 0, None]])
    assert _outcome({"ok": True}, landed) == LANDED


@pytest.mark.parametrize(
    ("answer", "told"),
    [
        ({"ok": True}, "landed"),
        ({"ok": True, "version": 2}, "landed"),
        ({"ok": True, "degraded": True}, "noted"),
        ({"ok": True, "note": "untracked-at-commit"}, "noted"),
        ({"ok": False, "reason": "epoch_required"}, "epoch_required"),
        ({"ok": False, "reason": "commit_unconfirmed", "degraded": True}, "none"),
        ({"ok": False, "reason": "internal: CasRetryable"}, "none"),
        ({"ok": False, "reason": "Something went wrong"}, "none"),
        ({"ok": False}, "none"),
        ({"ok": False, "reason": "stale_read_generation", "degraded": True}, "none"),
        ({}, "none"),
    ],
)
def test_only_a_plain_success_counts_as_one(answer: dict[str, Any], told: str) -> None:
    assert _outcome(answer).told == told


def test_a_version_checked_success_without_a_version_is_none() -> None:
    """That is what a path nobody tracks is told."""
    said = {"answer": {"ok": True}, "sent": str(EPOCH)}
    assert _fence.outcome(Sent("late", EPOCH), said, (LOST, LOST)).told == "noted"


def test_a_grant_is_read_against_the_moment_it_was_given() -> None:
    first = LOST._replace(generation=0, claims=[["EXCLUSIVE", 0, None]])
    assert _fence.grant(first, first) == HELD
    assert _fence.grant(first, LOST) == RECLAIMED
    for claims in ([], [["EXCLUSIVE", 0, None]] * 2):
        assert _fence.grant(first, first._replace(claims=claims)) == Grant("unknown")


# --- judging a round --------------------------------------------------------------------

UNANSWERED = Outcome("none")
TAKEN_EARLY = {**STOPPED.held, "checked": RECLAIMED}


@pytest.mark.parametrize(
    ("change", "word"),
    [
        ({}, PASSED),
        ({"states": ["S", "T"]}, CANNOT_TELL),
        ({"states": ["T", "S"]}, CANNOT_TELL),
        ({"states": ["T", ""]}, CANNOT_TELL),
        ({"early": 1}, CANNOT_TELL),
        ({"beats": [24, 23]}, CANNOT_TELL),
        ({"beats": [0, 0]}, CANNOT_TELL),
        ({"drift_ms": 2_001}, CANNOT_TELL),
        ({"epoch_moved": True}, CANNOT_TELL),
        ({"held": TAKEN_EARLY}, CANNOT_TELL),
        ({"held": {"ordinary": HELD}}, CANNOT_TELL),
        ({"reclaimed": {**STOPPED.reclaimed, "checked": HELD}}, CANNOT_TELL),
        ({"reclaimed": {**STOPPED.reclaimed, "ordinary": replace(RECLAIMED, trigger="reclaim_max_hold")}}, CANNOT_TELL),
        ({"reclaimed": {**STOPPED.reclaimed, "ordinary": replace(RECLAIMED, generation=2)}}, CANNOT_TELL),
        ({"reclaimed": {**STOPPED.reclaimed, "neighbour": RECLAIMED}}, CANNOT_TELL),
    ],
)
def test_a_stopped_writers_round_needs_every_sign_of_the_stop(change: dict[str, Any], word: str) -> None:
    assert _fence.judge_stopped(replace(STOPPED, **change)).word == word
    # A sign that is missing outranks even a late commit that landed: it may not have been late.
    landed = replace(STOPPED_CONTROL, **change)
    assert _fence.judge_stopped(landed).word == (REFUTED if word == PASSED else CANNOT_TELL)


_FALSE_SUCCESS = Outcome("landed")
_NOTED = Outcome("noted")


@pytest.mark.parametrize(
    ("commits", "word"),
    [
        ({"checked": _fence.LANDED_CHECKED}, REFUTED),
        ({"ordinary": LANDED}, REFUTED),
        # The store decides what landed, whatever the writer was told.
        ({"ordinary": replace(LANDED, told="none")}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, version=1, content="its own")}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, content="other")}, REFUTED),
        ({"ordinary": Outcome("none", content="other")}, REFUTED),
        # Told of a commit that the store does not have.
        ({"ordinary": _FALSE_SUCCESS}, REFUTED),
        ({"ordinary": _NOTED}, CANNOT_TELL),
        # The numbers are right and the reason is not.
        ({"checked": replace(_fence.OLD_GENERATION, told="version_mismatch")}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, numbers={"current_version": True})}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, counted={})}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, counted={"stale_read_generation": 2})}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, generation=1)}, REFUTED),
        ({"checked": replace(_fence.OLD_GENERATION, claims_kept=False)}, REFUTED),
        # The coordinator's word on why the grant is gone is best effort, the refusal is not.
        ({"ordinary": replace(_fence.NO_LONGER_HELD, reclaimed=False)}, CANNOT_TELL),
        ({"ordinary": replace(_fence.NO_LONGER_HELD, reclaimed=False, numbers={})}, REFUTED),
        ({"ordinary": replace(_fence.NO_LONGER_HELD, counted={"stale_read_generation": 1})}, REFUTED),
        ({"checked": UNANSWERED}, CANNOT_TELL),
        ({"checked": Outcome("epoch_required", named="none")}, CANNOT_TELL),
        ({"checked": Outcome("cas_unissuable")}, CANNOT_TELL),
        ({"checked": replace(_fence.OLD_GENERATION, named="other")}, CANNOT_TELL),
        # What one commit shows is not lost because another one was not answered.
        ({"ordinary": UNANSWERED, "checked": _fence.LANDED_CHECKED}, REFUTED),
        ({"neighbour": _fence.NO_LONGER_HELD}, CANNOT_TELL),
        ({"again": _fence.NO_LONGER_HELD}, CANNOT_TELL),
        ({"again": _FALSE_SUCCESS}, CANNOT_TELL),
    ],
)
def test_a_stopped_writers_late_commits_are_judged_by_the_answers_and_the_store(
    commits: dict[str, Outcome], word: str
) -> None:
    assert _fence.judge_stopped(with_commits(STOPPED, **commits)).word == word


_NOTHING_NEW = {"rows": 0, "newest": "other", "epoch": "same"}


@pytest.mark.parametrize(
    ("change", "word"),
    [
        ({}, PASSED),
        ({"exit": 3}, PASSED),
        ({"exit": 3, **_NOTHING_NEW}, CANNOT_TELL),
        ({"exit": 2, **_NOTHING_NEW}, CANNOT_TELL),
        ({"exit": 1}, CANNOT_TELL),
        # The command said that it advanced the epoch, and the store shows something else.
        (_NOTHING_NEW, REFUTED),
        ({"rows": 2}, REFUTED),
        ({"newest": "other"}, REFUTED),
        ({"epoch": "earlier"}, REFUTED),
        ({"epoch_moved": True}, CANNOT_TELL),
        ({"held": RECLAIMED}, CANNOT_TELL),
        ({"held": replace(HELD, generation=1)}, CANNOT_TELL),
        ({"client_file": "its own"}, REFUTED),
        ({"client_file": "other"}, REFUTED),
    ],
)
def test_an_old_epochs_round_needs_every_sign_of_the_advance(change: dict[str, Any], word: str) -> None:
    assert _fence.judge_advanced(replace(ADVANCED, **change)).word == word


@pytest.mark.parametrize(("unanswered", "word"), [("ordinary", REFUTED), ("client", CANNOT_TELL)])
def test_a_refused_clients_file_is_judged_whatever_the_other_commits_were_told(unanswered: str, word: str) -> None:
    """Its file says something only once the client was told that it was refused."""
    played = with_commits(replace(ADVANCED, client_file="its own"), **{unanswered: UNANSWERED})
    assert _fence.judge_advanced(played).word == word


@pytest.mark.parametrize(
    ("commits", "word"),
    [
        ({"ordinary": LANDED}, REFUTED),
        ({"checked": _fence.LANDED_CHECKED}, REFUTED),
        ({"client": _fence.LANDED_CHECKED}, REFUTED),
        # A writer that read again names the new number, and may commit.
        ({"checked": replace(_fence.LANDED_CHECKED, named="other")}, CANNOT_TELL),
        ({"client": replace(_fence.LANDED_CHECKED, named="none")}, CANNOT_TELL),
        ({"ordinary": _FALSE_SUCCESS}, REFUTED),
        ({"ordinary": _NOTED}, CANNOT_TELL),
        ({"client": UNANSWERED}, CANNOT_TELL),
        ({"checked": replace(_fence.OLD_EPOCH_CHECKED, told="stale_read_generation")}, REFUTED),
        ({"checked": replace(_fence.OLD_EPOCH_CHECKED, counted={})}, REFUTED),
        ({"ordinary": replace(_fence.OLD_EPOCH, claims_kept=False)}, REFUTED),
        ({"checked": replace(_fence.OLD_EPOCH_CHECKED, numbers={"current_version": True})}, REFUTED),
        ({"before": _fence.OLD_EPOCH_CHECKED}, CANNOT_TELL),
        ({"again": _fence.OLD_EPOCH_CHECKED}, CANNOT_TELL),
    ],
)
def test_an_old_epochs_late_commits_are_judged_by_the_answers_and_the_store(
    commits: dict[str, Outcome], word: str
) -> None:
    assert _fence.judge_advanced(with_commits(ADVANCED, **commits)).word == word


@pytest.mark.parametrize(
    ("judge", "played", "word"),
    [
        (_fence.judge_stopped_control, STOPPED_CONTROL, PASSED),
        (_fence.judge_stopped_control, STOPPED, REFUTED),
        (_fence.judge_stopped_control, with_commits(STOPPED_CONTROL, ordinary=LANDED), REFUTED),
        (_fence.judge_stopped_control, with_commits(STOPPED_CONTROL, checked=UNANSWERED), CANNOT_TELL),
        (_fence.judge_stopped_control, with_commits(STOPPED_CONTROL, checked=_FALSE_SUCCESS), REFUTED),
        (_fence.judge_stopped_control, replace(STOPPED_CONTROL, states=["T", "S"]), CANNOT_TELL),
        (_fence.judge_advanced_control, ADVANCED_CONTROL, PASSED),
        (_fence.judge_advanced_control, ADVANCED, REFUTED),
        (_fence.judge_advanced_control, with_commits(ADVANCED_CONTROL, client=_fence.OLD_EPOCH_CLIENT), REFUTED),
        (_fence.judge_advanced_control, with_commits(ADVANCED_CONTROL, ordinary=_fence.OLD_EPOCH), REFUTED),
        (_fence.judge_advanced_control, replace(ADVANCED_CONTROL, client_file=SEED), REFUTED),
        (_fence.judge_advanced_control, replace(ADVANCED_CONTROL, exit=2, rows=0), CANNOT_TELL),
    ],
)
def test_a_control_must_let_the_late_commits_in(judge: Callable[[Any], Verdict], played: Any, word: str) -> None:
    assert judge(played).word == word


@pytest.mark.parametrize("played", [STOPPED, STOPPED_CONTROL, ADVANCED, ADVANCED_CONTROL])
def test_a_round_reads_back_from_a_report_as_it_was_played(played: Any) -> None:
    assert _fence.read_back(type(played), json.loads(json.dumps(asdict(played)))) == played


def test_a_host_that_fails_after_a_refuted_round_does_not_hide_it(
    here: Host, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The last question of a leg goes to the store's owner, which may be gone by then."""
    hello = {"pin": Hidden({"tenant": "t", "store": "s"}), "secret": Hidden("x")}
    one = SimpleNamespace(hosts=(here, here), coordinators={here.label: SimpleNamespace(hello=hello)})
    stubs = {"provision": Store("s", Hidden("")), "check_time_left": None, "running_one": nullcontext(one)}
    for name, answer in stubs.items():
        monkeypatch.setattr(test_commit_fence, name, Mock(return_value=answer))
    run = Run((here, here), ({}, {}), "a" * 40, tmp_path)
    landed = with_commits(ADVANCED, client=_fence.LANDED_CHECKED)

    for played, error in ((landed, Refuted), (ADVANCED, HostFailed)):
        monkeypatch.setattr(test_commit_fence, "changed_functions", Mock(side_effect=[set(), HostFailed("gone")]))
        leg = test_commit_fence.Leg("old_epoch", lambda *_, played=played: played, _fence.judge_advanced)
        with pytest.raises(error):
            test_commit_fence.play(run, (Mock(), Hidden("")), leg)
        assert _fence.read_back(_fence.Advanced, run.report["old_epoch"][0]) == played
