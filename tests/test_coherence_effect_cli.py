"""The effect reconciler's verbs: ``agent-coherence-effect-identity``,
``-settle`` and ``-record``.

The live tests run a real coordinator whose reconciler file names the
identity the ``identity`` verb printed. The exit-code tests run against a
stand-in coordinator that answers each route as scripted, and records what
reached it, so a test can show that nothing was sent.
"""

from __future__ import annotations

import http.server
import json
import threading
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from ccs.adapters.claude_code.effect_reconciler import read_effect_reconciler
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, ensure_coordinator, stop_coordinator
from ccs.cli import coherence_effect
from ccs.cli._coherence_client import post_with_stored_principal, resolve_endpoint
from ccs.core.basis import EffectBasisMember
from ccs.core.effect_wire import record_to_wire
from ccs.core.exceptions import CoherenceDirRefused
from ccs.core.types import EffectRecord
from tests.pid_lock_helpers import write_coordinator_pid_file

#: The verbs' exit codes, pinned by number; 3 is the status self-test's.
_EXIT_DONE, _EXIT_USAGE, _EXIT_FAILED, _EXIT_NOT_SERVED = 0, 1, 2, 4
_SESSION_VAR = "CLAUDE_CODE_SESSION_ID"
_KEY = "post-weekly-summary"
_EVIDENCE = "e" * 64
_PAYLOAD = "a" * 64
_SETTLE_ROUTE, _RECORD_ROUTE = "/hooks/effect-settle", "/hooks/effect-record"

_VERB_RUNS = {
    "settle": lambda argv: coherence_effect.settle_main(["--rejected", "--evidence-digest", _EVIDENCE, *argv]),
    "record": coherence_effect.record_main,
}


def _session_agent(session_id: str) -> str:
    """A session's session-level identity, by the derivation the guide states:
    computed here, never read back from the code under test."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"ccs-agent:claude-session-{session_id}"))


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0,
        port_file_retry_attempts=10,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
        spawn_self_probe_attempts=20,
    )


@pytest.fixture
def git_workspace(tmp_path: Path) -> Path:
    """A workspace with a ``.git`` marker, holding ``plan.md`` tracked."""
    (tmp_path / ".git").mkdir()
    (tmp_path / "plan.md").write_text("# Plan\n")
    (tmp_path / ".coherence").mkdir(mode=0o700)
    (tmp_path / ".coherence" / "tracked.yaml").write_text("- plan.md\n")
    return tmp_path


class _StandIn(http.server.BaseHTTPRequestHandler):
    """A coordinator of another build: answers each POST route from
    ``answers`` (route -> (status, body)), every other route 404, and records
    each route in ``seen``."""

    answers: dict[str, tuple[int, Any]] = {}
    seen: list[str] = []

    def do_POST(self) -> None:  # noqa: N802 - stdlib name
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.seen.append(self.path)
        status, body = self.answers.get(self.path, (404, {"error": "unknown route"}))
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, *_args: Any) -> None:
        return


@pytest.fixture
def stand_in(git_workspace: Path) -> Iterator[Path]:
    """``git_workspace`` wired to a :class:`_StandIn` whose pid file has no
    backend line (the Python coordinator's format)."""
    httpd = http.server.HTTPServer(("127.0.0.1", 0), _StandIn)
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    coherence = git_workspace / ".coherence"
    write_coordinator_pid_file(coherence, httpd.server_address[1], pid=999)
    (coherence / "hook.secret").write_text("test-secret")
    _StandIn.answers, _StandIn.seen = {}, []
    try:
        yield git_workspace
    finally:
        httpd.shutdown()
        httpd.server_close()


def _printed_identity(capsys: pytest.CaptureFixture[str]) -> tuple[str, str, str]:
    """Run the identity verb: the session, identity and file line it printed."""
    assert coherence_effect.identity_main([]) == _EXIT_DONE
    out = capsys.readouterr().out.splitlines()
    prefix = "agent-coherence-effect-identity: "
    assert all(line.startswith(prefix) for line in out), out
    session = out[0].removeprefix(f"{prefix}session ")
    identity = out[1].removeprefix(f"{prefix}identity ")
    file_line = out[2].removeprefix(f"{prefix}write to .coherence/effect-reconciler.json: ")
    return session, identity, file_line


def _name_reconciler(workspace: Path, file_line: str) -> None:
    (workspace / ".coherence" / "effect-reconciler.json").write_text(f"{file_line}\n")


def _begin_as(workspace: Path, session: str) -> dict:
    """A worker session reads ``plan.md`` and begins :data:`_KEY` on it, as a
    hook session sends each request: presenting its stored principal."""
    endpoint = resolve_endpoint(workspace)
    post_with_stored_principal(endpoint, workspace, "/hooks/pre-read", {"session_id": session, "path": "plan.md"})
    return post_with_stored_principal(endpoint, workspace, "/hooks/effect-begin", {
        "session_id": session, "key": _KEY, "payload_digest": _PAYLOAD,
        "basis": [{"path": "plan.md", "version": 1}],
    })


# --- identity -----------------------------------------------------------------


def test_identity_prints_a_fresh_lowercase_session_its_identity_and_the_file_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Each run mints another session, written as a lowercase version-4 UUID;
    the identity is the one that session's principal binds to; the file line
    names that identity in the file's one form, which the start reads back as
    that identity. Prevents an operator naming a session by hand (an agent's
    own, or an uppercase spelling, which derives another identity)."""
    first_session, identity, file_line = _printed_identity(capsys)
    second_session, _, _ = _printed_identity(capsys)

    assert first_session != second_session
    parsed = uuid.UUID(first_session)
    assert str(parsed) == first_session and parsed.version == 4
    assert identity == _session_agent(first_session)
    assert json.loads(file_line) == {"format": 1, "reconciler": identity}


def test_identity_takes_no_session(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        coherence_effect.identity_main(["--session", str(uuid.uuid4())])

    assert stopped.value.code == _EXIT_USAGE


def test_the_settle_help_says_rejected_only_when_the_effect_cannot_still_happen(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The reconciler's operator reads ``--help``, not the guide: a key a
    lookup found nothing for may still be fired by a worker that is running,
    or by a call already sent, and the lookup may miss a write or show one
    that is only queued, so the help names each."""
    with pytest.raises(SystemExit) as stopped:
        coherence_effect.settle_main(["--help"])

    shown = " ".join(capsys.readouterr().out.split())
    assert stopped.value.code == 0
    assert "only when it did not happen and cannot still happen" in shown
    assert "When you cannot tell, do not settle it." in shown
    assert "no worker that may fire it is still running" in shown
    assert "no call already sent can still land" in shown
    assert "a lookup that found nothing shows every write the outside system has applied" in shown
    assert "Do not settle one the outside system has only accepted or queued" in shown


def test_the_printed_identity_starts_a_coordinator_and_the_raw_session_refuses_it(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The file line as printed names the reconciler; the raw session id
    written in its place refuses the start, and the refusal points at the
    verb that prints the identity."""
    session, identity, file_line = _printed_identity(capsys)

    _name_reconciler(git_workspace, json.dumps({"format": 1, "reconciler": session}))
    with pytest.raises(CoherenceDirRefused) as refused:
        read_effect_reconciler(git_workspace)
    _name_reconciler(git_workspace, file_line)

    assert "agent-coherence-effect-identity" in str(refused.value)
    assert read_effect_reconciler(git_workspace) == uuid.UUID(identity)


# --- settle and record, live ----------------------------------------------------


def test_the_named_reconciler_settles_a_workers_key_that_the_worker_cannot_settle(
    git_workspace: Path, fast_cfg: LifecycleConfig, capsys: pytest.CaptureFixture[str]
) -> None:
    """The file names the identity the verb printed. A worker begins a key;
    the worker's own settle is refused ``effect_reconciler_only`` (exit 2);
    the reconciler's settles it (exit 0), the verb printing the identity it
    acted as; and the record reads back settled by that identity."""
    session, identity, file_line = _printed_identity(capsys)
    _name_reconciler(git_workspace, file_line)
    worker = str(uuid.uuid4())
    ensure_coordinator(git_workspace, config=fast_cfg)
    try:
        assert _begin_as(git_workspace, worker)["ok"] is True
        root = ["--root", str(git_workspace)]

        worker_rc = coherence_effect.settle_main([*root, "--session", worker, "--confirmed",
                                                 "--evidence-digest", _EVIDENCE, _KEY])
        worker_err = capsys.readouterr().err
        settle_rc = coherence_effect.settle_main([*root, "--session", session, "--rejected",
                                                 "--evidence-digest", _EVIDENCE, _KEY])
        settled = capsys.readouterr()
        record_rc = coherence_effect.record_main([*root, "--session", session, _KEY])
        record = capsys.readouterr().out
    finally:
        stop_coordinator(git_workspace)

    assert worker_rc == _EXIT_FAILED
    assert f"agent-coherence-effect-settle: {_KEY}: not settled (effect_reconciler_only, state unknown)" in worker_err
    assert settle_rc == _EXIT_DONE, settled.err
    assert settled.out.splitlines() == [
        f"agent-coherence-effect-settle: acting as session agent {identity}",
        f"agent-coherence-effect-settle: settled {_KEY} as rejected "
        f"(owner {_session_agent(worker)}, settled by {identity})",
    ]
    assert session not in settled.out
    assert record_rc == _EXIT_DONE
    assert f"{_KEY}: state rejected, owner {_session_agent(worker)}," in record
    assert f"settled by {identity} at " in record
    assert f"{_KEY}: payload digest {_PAYLOAD}, evidence digest {_EVIDENCE}" in record
    assert f"{_KEY}: basis plan.md at version 1" in record


# --- usage: nothing sent ----------------------------------------------------------


@pytest.mark.parametrize("verb", sorted(_VERB_RUNS))
def test_with_no_session_flag_the_verb_refuses_even_when_the_harness_names_a_session(
    stand_in: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], verb: str
) -> None:
    """In an agent's shell ``CLAUDE_CODE_SESSION_ID`` names the agent's own
    session: the verb never acts as it. Exit 1, nothing sent. Prevents an
    agent settling its own key as though it were the reconciler."""
    monkeypatch.setenv(_SESSION_VAR, str(uuid.uuid4()))

    rc = _VERB_RUNS[verb](["--root", str(stand_in), _KEY])

    assert rc == _EXIT_USAGE
    assert "--session" in capsys.readouterr().err
    assert _StandIn.seen == []


@pytest.mark.parametrize(
    ("argv", "says"),
    [
        (["--session", str(uuid.uuid4()).upper(), _KEY], "lowercase"),
        (["--session", "not-a-session", _KEY], "lowercase"),
        (["--session", str(uuid.uuid4()), "k" * 256], "1 to 255 UTF-8 bytes"),
        (["--session", str(uuid.uuid4()), ""], "1 to 255 UTF-8 bytes"),
    ],
    ids=["uppercase-session", "not-a-uuid", "key-too-long", "empty-key"],
)
@pytest.mark.parametrize("verb", sorted(_VERB_RUNS))
def test_a_session_or_key_outside_its_form_is_refused_and_nothing_sent(
    stand_in: Path, capsys: pytest.CaptureFixture[str], verb: str, argv: list[str], says: str
) -> None:
    """An uppercase session id derives another identity from the same UUID,
    so it is refused rather than acted as."""
    rc = _VERB_RUNS[verb](["--root", str(stand_in), *argv])

    assert rc == _EXIT_USAGE
    assert says in capsys.readouterr().err
    assert _StandIn.seen == []


@pytest.mark.parametrize("digest", ["E" * 64, "e" * 63, "g" * 64], ids=["uppercase", "short", "not-hex"])
def test_an_evidence_digest_outside_its_form_is_refused_and_nothing_sent(
    stand_in: Path, capsys: pytest.CaptureFixture[str], digest: str
) -> None:
    rc = coherence_effect.settle_main([
        "--root", str(stand_in), "--session", str(uuid.uuid4()), "--confirmed", "--evidence-digest", digest, _KEY,
    ])

    assert rc == _EXIT_USAGE
    assert "evidence_digest must be 64 lowercase hex characters" in capsys.readouterr().err
    assert _StandIn.seen == []


@pytest.mark.parametrize("outcome", [[], ["--confirmed", "--rejected"]], ids=["neither", "both"])
def test_a_settle_names_exactly_one_outcome(stand_in: Path, outcome: list[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        coherence_effect.settle_main([
            "--root", str(stand_in), "--session", str(uuid.uuid4()), *outcome, "--evidence-digest", _EVIDENCE, _KEY,
        ])

    assert stopped.value.code == _EXIT_USAGE
    assert _StandIn.seen == []


# --- the coordinator's answers ----------------------------------------------------


def _settle(workspace: Path) -> int:
    return coherence_effect.settle_main([
        "--root", str(workspace), "--session", str(uuid.uuid4()), "--confirmed", "--evidence-digest", _EVIDENCE, _KEY,
    ])


def test_a_typed_settle_refusal_exits_2_naming_the_reason_and_the_records_state(
    stand_in: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _StandIn.answers = {_SETTLE_ROUTE: (200, {"ok": False, "reason": "effect_not_owner", "record": {"state": "unknown"}})}

    rc = _settle(stand_in)

    assert rc == _EXIT_FAILED
    assert f"agent-coherence-effect-settle: {_KEY}: not settled (effect_not_owner, state unknown)" in (
        capsys.readouterr().err
    )


def test_an_unconfirmed_settle_exits_2_and_says_to_read_the_key_before_acting_again(
    stand_in: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The settle may have landed: never reported as settled, never as
    refused, so no one settles again before reading the key."""
    _StandIn.answers = {_SETTLE_ROUTE: (200, {
        "ok": False, "degraded": True, "reason": "commit_unconfirmed", "held_by": "watchdog_timeout",
    })}

    rc = _settle(stand_in)

    assert rc == _EXIT_FAILED
    assert (
        f"agent-coherence-effect-settle: {_KEY}: the coordinator could not confirm the settle "
        "(commit_unconfirmed); its outcome is unknown: read the key with "
        "agent-coherence-effect-record before acting again"
    ) in capsys.readouterr().err


@pytest.mark.parametrize(
    ("answer", "says"),
    [
        ({"ok": False, "reason": "effect_not_found", "record": None}, f"{_KEY}: no record (effect_not_found)"),
        ({"ok": False, "degraded": True}, "the coordinator could not confirm the record (?)"),
    ],
    ids=["never-begun", "cut-short"],
)
def test_a_record_with_no_answer_to_print_exits_2(
    stand_in: Path, capsys: pytest.CaptureFixture[str], answer: dict, says: str
) -> None:
    _StandIn.answers = {_RECORD_ROUTE: (200, answer)}

    rc = coherence_effect.record_main(["--root", str(stand_in), "--session", str(uuid.uuid4()), _KEY])

    assert rc == _EXIT_FAILED
    assert says in capsys.readouterr().err


def test_a_coordinator_without_the_route_exits_4(stand_in: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc = _settle(stand_in)

    assert rc == _EXIT_NOT_SERVED
    assert "POST /hooks/effect-settle answered HTTP 404" in capsys.readouterr().err


def test_a_node_coordinator_exits_4_with_nothing_sent(stand_in: Path, capsys: pytest.CaptureFixture[str]) -> None:
    pid_file = stand_in / ".coherence" / "server.pid"
    pid_file.write_text(f"{pid_file.read_text()}backend=node\n")

    rc = _settle(stand_in)

    assert rc == _EXIT_NOT_SERVED
    assert "the Python coordinator only" in capsys.readouterr().err
    assert _StandIn.seen == []


def test_with_no_coordinator_running_the_verb_exits_2_and_starts_none(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rc = _settle(git_workspace)

    assert rc == _EXIT_FAILED
    assert capsys.readouterr().err
    assert not (git_workspace / ".coherence" / "server.pid").exists()


def test_an_answer_that_is_not_ok_true_is_never_reported_settled(
    stand_in: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``ok`` absent or a truthy non-boolean: a refusal line, exit 2."""
    _StandIn.answers = {_SETTLE_ROUTE: (200, {"ok": "yes", "record": {"state": "confirmed"}})}

    rc = _settle(stand_in)

    captured = capsys.readouterr()
    assert rc == _EXIT_FAILED
    assert "settled " not in captured.out
    assert f"{_KEY}: not settled (?, state confirmed)" in captured.err


#: What each verb's line says of an ``ok`` answer that does not answer it.
_UNANSWERED = {
    "settle": (
        "the coordinator's answer holds no settle of this key, in the outcome and with the evidence "
        "sent, that this tool can read; the settle may have landed: read the key with "
        "agent-coherence-effect-record before settling again"
    ),
    "record": "the coordinator's answer holds no record of this key that this tool can read (a coordinator of another build?)",
}


def _settled_wire(**changes: Any) -> dict:
    """A well-formed record of :data:`_KEY` settled ``confirmed`` with
    :data:`_EVIDENCE`, the settle :func:`_settle` sends, with ``changes``."""
    wire = record_to_wire(EffectRecord(
        key=_KEY, payload_digest=_PAYLOAD, state="confirmed", owner=uuid.UUID(int=1),
        basis=(EffectBasisMember("plan.md", 1),), begun_at=1.0,
        settled_at=2.0, settled_by=uuid.UUID(int=2), evidence_digest=_EVIDENCE,
    ))
    return {**wire, **changes}


_UNANSWERING = {
    "no-record": {"ok": True},
    "null-record": {"ok": True, "record": None},
    "partial-record": {"ok": True, "record": {"state": "confirmed"}},
    "invalid-owner": {"ok": True, "record": _settled_wire(owner="not-a-uuid")},
    "another-key": {"ok": True, "record": _settled_wire(key="another-key")},
}


def _run_verb(verb: str, workspace: Path) -> int:
    if verb == "settle":
        return _settle(workspace)
    return coherence_effect.record_main(["--root", str(workspace), "--session", str(uuid.uuid4()), _KEY])


def _printed_nothing_but_the_session(out: str) -> bool:
    return [line for line in out.splitlines() if ": acting as session agent " not in line] == []


@pytest.mark.parametrize("verb", ["settle", "record"])
@pytest.mark.parametrize("answer", _UNANSWERING.values(), ids=_UNANSWERING.keys())
def test_an_ok_answer_that_is_not_the_keys_record_exits_2_and_is_never_reported_done(
    stand_in: Path, capsys: pytest.CaptureFixture[str], verb: str, answer: dict
) -> None:
    """A script takes exit 0 as done: an answer that says ``ok`` but holds no
    record of the key this tool can read is not one."""
    _StandIn.answers = {f"/hooks/effect-{verb}": (200, answer)}

    rc = _run_verb(verb, stand_in)

    captured = capsys.readouterr()
    assert rc == _EXIT_FAILED
    assert _printed_nothing_but_the_session(captured.out)
    assert f"agent-coherence-effect-{verb}: {_KEY}: {_UNANSWERED[verb]}" in captured.err


@pytest.mark.parametrize(
    "record",
    [_settled_wire(state="rejected"), _settled_wire(evidence_digest="f" * 64)],
    ids=["other-outcome", "other-evidence"],
)
def test_a_settle_answered_with_another_outcome_or_evidence_is_never_reported_settled(
    stand_in: Path, capsys: pytest.CaptureFixture[str], record: dict
) -> None:
    _StandIn.answers = {_SETTLE_ROUTE: (200, {"ok": True, "record": record})}

    rc = _settle(stand_in)

    captured = capsys.readouterr()
    assert rc == _EXIT_FAILED
    assert _printed_nothing_but_the_session(captured.out)
    assert f"agent-coherence-effect-settle: {_KEY}: {_UNANSWERED['settle']}" in captured.err


@pytest.mark.parametrize("verb", ["settle", "record"])
def test_an_ok_answer_with_the_keys_record_is_reported_done(
    stand_in: Path, capsys: pytest.CaptureFixture[str], verb: str
) -> None:
    """The check refuses only what the coordinator could not have answered."""
    _StandIn.answers = {f"/hooks/effect-{verb}": (200, {"ok": True, "record": _settled_wire()})}

    rc = _run_verb(verb, stand_in)

    assert rc == _EXIT_DONE
    assert capsys.readouterr().err == ""
