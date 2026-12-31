# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The runner of the two-host tests, on one machine and without a
database: what it refuses, how it judges, and what it may write down."""

from __future__ import annotations

import ast
import json
import os
import re
import runpy
import signal
import struct
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from tests.two_host import _agent, _capture, _hosts, _race, _report
from tests.two_host._hosts import Agent, Hidden, Host, HostFailed, Refused
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, ROUNDS, Round
from tests.two_host._samples import dead_report, fence_report, head

REPO_ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).parent


def _soon(is_true: Callable[[], bool], within: float = 30) -> bool:
    until = time.monotonic() + within
    while not is_true() and time.monotonic() < until:
        time.sleep(0.02)
    return is_true()


TOOL = runpy.run_path(str(REPO_ROOT / "tools" / "run_two_host.py"))
SCENARIOS = TOOL["SCENARIOS"]
RUN = "0badc0de"
A, B = _report.HOSTS


# --- two machines, and the code they run ------------------------------------------------


def _facts(machine: str = "m1", boot: str = "b1", *, mounted: bool = False) -> dict[str, Any]:
    return {"machine": Hidden(machine), "boot": Hidden(boot), "boot_is_mounted": mounted}


@pytest.mark.parametrize(
    ("second", "why"),
    [
        (_facts("m1", "b1"), "the same machine id"),
        (_facts("m1", "b2"), "the same machine id"),
        (_facts("m2", "b1"), "the same boot id"),
        (_facts("", "b2"), "no machine id"),
        (_facts("m2", ""), "no boot id"),
        (_facts("m2", "b2", mounted=True), "mounted over"),
    ],
    ids=["itself", "a-cloned-disk", "a-container", "no-machine-id", "no-boot-id", "a-mounted-boot-id"],
)
def test_runner_refuses_one_machine(second: dict[str, Any], why: str) -> None:
    for pair in ((_facts(), second), (second, _facts())):
        with pytest.raises(Refused, match=why):
            _hosts.check_two_machines(*pair)
    _hosts.check_two_machines(_facts(), _facts("m2", "b2"))


@pytest.fixture
def here(tmp_path: Path) -> Host:
    """This machine as a host."""
    return Host("host-a", tmp_path / "agents.log", python=sys.executable, folder=str(tmp_path))


def test_an_agent_must_run_the_code_and_the_machine_the_run_began_with(here: Host) -> None:
    seen = _hosts.look(here)
    _hosts.check_code(seen, here.tree, seen["digest"])
    for tree, digest in ((here.tree, "0" * 64), ("/elsewhere", seen["digest"])):
        with pytest.raises(Refused, match="other code"):
            _hosts.check_code(seen, tree, digest)

    _hosts.look(replace(here, identity=_hosts.identity_of(seen)))
    for name in ("machine", "boot", "code"):
        other = _hosts.identity_of({**seen, name: Hidden("another")})
        with pytest.raises(Refused, match="another machine or other code"):
            _hosts.look(replace(here, identity=other))


def test_the_digest_covers_every_file_by_name_and_content(tmp_path: Path) -> None:
    for name in ("src/ccs/a.py", "tests/two_host/b.py", "examples/cross_host/c.sh", "src/ccs/__pycache__/a.pyc"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(name)
    digest = lambda: _agent.tree_digest(_agent.shipped_files(tmp_path))  # noqa: E731
    before = digest()

    (tmp_path / "src/ccs/__pycache__/a.pyc").write_text("compiled again")
    assert digest() == before
    (tmp_path / "src/ccs/a.py").write_text("changed")
    changed = digest()
    (tmp_path / "src/ccs/a.py").rename(tmp_path / "src/ccs/z.py")
    assert len({before, changed, digest()}) == 3


def test_the_shipped_archive_has_the_digest_of_its_unpacked_tree(tmp_path: Path) -> None:
    data, digest = _hosts.archive("HEAD")
    subprocess.run(["tar", "-C", str(tmp_path), "-xf", "-"], input=data, check=True)
    assert _agent.tree_digest(_agent.shipped_files(tmp_path)) == digest


@pytest.mark.parametrize(("left", "refused"), [(None, False), (301, False), (299, True), (-5, True)])
def test_a_leg_is_refused_when_a_host_is_about_to_stop(
    left: int | None, refused: bool, here: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_hosts, "look", lambda _: {"seconds_left": left})
    if not refused:
        _hosts.check_time_left([here], 300)
        return
    with pytest.raises(Refused, match="shuts itself down"):
        _hosts.check_time_left([here], 300)


@pytest.mark.parametrize("fails", ["the archive", "the answer"])
def test_a_failed_upload_leaves_no_directory(
    fails: str, here: Host, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / ("home" if fails == "the archive" else "a home")
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    data = b"no archive" if fails == "the archive" else _hosts.archive("HEAD")[0]
    with pytest.raises(HostFailed if fails == "the archive" else Refused):
        _hosts.ship(here, data)
    assert list((home / "two-host-runs").iterdir()) == []


def test_only_a_directory_of_a_run_is_removed(here: Host) -> None:
    kept, made = Path(here.folder) / "kept", Path(here.folder) / "two-host-runs" / ("0badc0de" * 2)
    for folder in (kept, made):
        folder.mkdir(parents=True)
    for folder in (str(kept), f"{kept} {made}", f"{made}/..", f"{made}\n", ""):
        with pytest.raises(Refused, match="not a directory that a run made"):
            _hosts.remove([replace(here, folder=folder)])
    gone = replace(here, label="host-b", prefix=Hidden(("false",)), folder=str(made))
    with pytest.raises(HostFailed, match="still on host-b,"):
        _hosts.remove([gone, replace(here, folder=str(made))])
    assert (kept.is_dir(), made.is_dir()) == (True, False)


_HELLO = '{"machine": "m", "boot": "b", "code": "c", "digest": "d", "address": "a"}'


# --- agents that do not answer ----------------------------------------------------------


def test_silence_and_death_are_failures_of_the_host(here: Host, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(HostFailed, match="ended|gone"):
        Agent(replace(here, python="false"), "look")
    monkeypatch.setattr(Agent.answer, "__defaults__", (0.3,))
    with pytest.raises(HostFailed, match="no answer within"):
        Agent(replace(here, python="sleep 3 #"), "look")


def _speaker(tmp_path: Path, *lines: str) -> str:
    """An interpreter that answers with fixed lines, whatever it is asked. ``!`` waits first."""
    said = "; ".join(f"sleep 0.6; echo '{line[1:]}'" if line[0] == "!" else f"echo '{line}'" for line in lines)
    script = tmp_path / "speaker.sh"
    script.write_text(f"{said}; exec cat >/dev/null\n")
    return f"sh {script} #"


@pytest.mark.parametrize("said", ["", "host-b", "::1", "192.0.2.1'; id; '", "192.0.2.1\n"])
def test_a_host_names_an_address_and_nothing_else(said: str) -> None:
    """It goes into a script on the other host."""
    with pytest.raises(Refused, match="did not name an IPv4 address"):
        _hosts.address_of({"address": Hidden(said)})
    assert _hosts.address_of({"address": Hidden("192.0.2.1")}).reveal() == "192.0.2.1"


def test_a_machine_without_a_network_still_runs_an_agent(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_route(*_: Any) -> None:
        raise OSError("Network is unreachable")

    monkeypatch.setattr(_agent.socket.socket, "connect", no_route, raising=False)
    assert _agent.own_address() == ""


def test_an_error_is_no_answer(here: Host, tmp_path: Path) -> None:
    agent = Agent(replace(here, python=_speaker(tmp_path, _HELLO, '{"error": "CoordinatorUnavailable"}')), "drive")
    assert os.getpgid(agent._process.pid) != os.getpgid(0), "Ctrl-C would end the agent"
    with pytest.raises(HostFailed, match="drive on host-a: CoordinatorUnavailable"):
        agent.ask("status")
    agent.close()


def test_a_late_answer_is_never_taken_for_the_next_one(here: Host, tmp_path: Path) -> None:
    agent = Agent(replace(here, python=_speaker(tmp_path, _HELLO, '!{"late": 1}')), "drive")
    agent.send(do="commit")
    with pytest.raises(HostFailed, match="no answer within"):
        agent.answer(0.1)
    with pytest.raises(HostFailed, match="ended|gone"):
        agent.ask("read")
    agent.close()


def test_a_failing_check_prints_no_secret_and_no_address(tmp_path: Path) -> None:
    """pytest prints the values of a failed check, and the command of one that
    timed out. The run's own flags keep it from printing every argument too."""
    secret, address = "5ec2e7" * 10, "203.0.113.77"
    (tmp_path / "values.json").write_text(json.dumps([secret, address]))
    (tmp_path / "test_child.py").write_text(
        "import json\n"
        "from pathlib import Path\n"
        "from tests.two_host._hosts import Agent, Hidden, Host\n"
        "HERE = Path(__file__).parent\n"
        "SECRET, ADDRESS = map(Hidden, json.loads((HERE / 'values.json').read_text()))\n"
        "HOST = Host('host-a', HERE / 'log', Hidden(('sh', '-c', 'sleep 9', ADDRESS.reveal())))\n"
        "def test_values(): assert {'secret': SECRET, 'address': ADDRESS} == {}\n"
        "def test_two_values(): assert SECRET == ADDRESS\n"
        "def test_host(): assert HOST is None\n"
        "def test_command(): HOST.run('true', within=0.1)\n"
        "def test_agent(): Agent(Host('a', HOST.log, python='false'), 'drive', secret=SECRET.reveal())\n"
        "def test_complaint(): Host('a', HOST.log).run(f'echo {ADDRESS.reveal()} >&2; false')\n"
    )
    command = [sys.executable, *TOOL["PYTEST"], "--rootdir", str(tmp_path)]
    child = subprocess.run(
        [*command, f"--junitxml={tmp_path / 'junit.xml'}", str(tmp_path / "test_child.py")],
        env={"PATH": "/usr/bin:/bin", "PYTHONPATH": f"{REPO_ROOT / 'src'}:{REPO_ROOT}"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert "6 failed" in child.stdout, child.stdout + child.stderr
    shown = child.stdout + child.stderr + (tmp_path / "junit.xml").read_text()
    assert [value for value in (secret[:12], address) if value in shown] == []
    assert (tmp_path / "log").read_text() == f"{address}\n"


# --- judging a round --------------------------------------------------------------------

WON, LOST = {"ok": True, "version": 2}, {"ok": False, "reason": "version_mismatch", "current_version": 2}
NONE = {"answer": "none"}
FORCED = Round(
    answers={A: WON, B: LOST},
    stored_version=2,
    stored_from=A,
    refusals=1,
    waited_ms={A: 14, B: 12},
    reads={A: _race.AS_STORED, B: _race.AS_STORED},
)
CLIENT = replace(FORCED, waited_ms={}, files={A: "its own", B: _race.SEED})
CONTROL = replace(FORCED, answers={A: {"ok": True, "version": 3}, B: WON}, stored_version=3, refusals=0)


@pytest.mark.parametrize(
    ("answer", "is_typed"),
    [
        ({"ok": True, "version": 2, "path": "p"}, True),
        ({"ok": False, "reason": "version_mismatch", "current_version": 2}, True),
        ({"ok": False, "reason": "other_holder", "current_version": 1}, True),
        ({"ok": True}, False),
        ({"ok": True, "version": True}, False),
        ({"ok": False, "reason": "internal: CasRetryable", "current_version": 1}, False),
        ({"ok": False, "reason": "commit_unconfirmed", "current_version": 1}, False),
        ({"ok": False, "reason": "version_mismatch"}, False),
        ({"error": "CoordinatorUnavailable"}, False),
        ({}, False),
        (None, False),
    ],
)
def test_only_a_typed_answer_counts_as_one(answer: dict[str, Any] | None, is_typed: bool) -> None:
    assert ("ok" in _race.typed(answer)) is is_typed


@pytest.mark.parametrize(
    ("judge", "played", "word"),
    [
        (_race.judge_forced, FORCED, PASSED),
        # The link was cut while both waited: the store shows one clean winner, and no client heard.
        (_race.judge_forced, replace(FORCED, answers={A: NONE, B: NONE}), CANNOT_TELL),
        (_race.judge_forced, replace(FORCED, answers={A: WON, B: NONE}), CANNOT_TELL),
        (_race.judge_forced, replace(FORCED, answers={A: WON}), CANNOT_TELL),
        (_race.judge_forced, replace(FORCED, waited_ms={A: 14}), CANNOT_TELL),
        (_race.judge_forced, replace(FORCED, answers={A: WON, B: WON}), REFUTED),
        (_race.judge_forced, replace(FORCED, answers={A: LOST, B: LOST}), REFUTED),
        (_race.judge_forced, replace(FORCED, answers={A: WON, B: {**LOST, "reason": "other_holder"}}), REFUTED),
        (_race.judge_forced, replace(FORCED, answers={A: WON, B: {**LOST, "current_version": 3}}), REFUTED),
        (_race.judge_forced, replace(FORCED, answers={A: {"ok": True, "version": 3}, B: LOST}), REFUTED),
        (_race.judge_forced, replace(FORCED, stored_from=B), REFUTED),
        (_race.judge_forced, replace(FORCED, stored_from=None), REFUTED),
        (_race.judge_forced, replace(FORCED, stored_version=3), REFUTED),
        (_race.judge_forced, replace(FORCED, refusals=0), REFUTED),
        (_race.judge_forced, replace(FORCED, refusals=2), REFUTED),
        (_race.judge_forced, replace(FORCED, reads={A: _race.AS_STORED, B: "other"}), REFUTED),
        (_race.judge_forced, replace(FORCED, reads={A: _race.AS_STORED}), REFUTED),
        # What is wrong outranks what was not seen.
        (_race.judge_forced, replace(FORCED, waited_ms={}, answers={A: WON, B: WON}), REFUTED),
        (_race.judge_client, CLIENT, PASSED),
        (_race.judge_client, replace(CLIENT, refusals=0), PASSED),
        (_race.judge_client, replace(CLIENT, refusals=2), REFUTED),
        (_race.judge_client, replace(CLIENT, files={A: "its own", B: "its own"}), REFUTED),
        (_race.judge_client, replace(CLIENT, files={A: "other", B: _race.SEED}), REFUTED),
        (_race.judge_client, replace(CLIENT, answers={A: WON, B: NONE}), CANNOT_TELL),
        (_race.judge_client, replace(CLIENT, answers={A: WON, B: WON}), REFUTED),
        (_race.judge_control, CONTROL, PASSED),
        (_race.judge_control, FORCED, REFUTED),
        (_race.judge_control, replace(CONTROL, refusals=1), REFUTED),
        (_race.judge_control, replace(CONTROL, stored_from=B), REFUTED),
        (_race.judge_control, replace(CONTROL, reads={A: "other", B: _race.AS_STORED}), REFUTED),
        (_race.judge_control, replace(CONTROL, waited_ms={B: 3}), CANNOT_TELL),
        (_race.judge_control, replace(CONTROL, answers={A: NONE, B: WON}), CANNOT_TELL),
    ],
)
def test_a_round_is_judged_by_both_answers_and_the_store(
    judge: Callable[[Round], _race.Verdict], played: Round, word: str
) -> None:
    assert judge(played).word == word


def test_a_leg_needs_every_round_and_the_worst_one_decides() -> None:
    unseen, wrong = replace(FORCED, waited_ms={}), replace(FORCED, refusals=0)
    for rounds, word in (
        ([FORCED] * ROUNDS, PASSED),
        ([], CANNOT_TELL),
        ([FORCED] * (ROUNDS - 1), CANNOT_TELL),
        ([FORCED] * (ROUNDS + 1), CANNOT_TELL),
        ([FORCED] * (ROUNDS - 1) + [unseen], CANNOT_TELL),
        ([unseen] + [FORCED] * (ROUNDS - 2) + [wrong], REFUTED),
        ([FORCED, wrong], REFUTED),
    ):
        assert _race.judge_leg(rounds, _race.judge_forced).word == word, len(rounds)
    assert _race.judge_leg([], _race.judge_forced, 0).word == CANNOT_TELL


def test_a_leg_ends_at_a_refuted_round_so_that_nothing_later_can_hide_it() -> None:
    unseen, wrong = replace(FORCED, waited_ms={}), replace(FORCED, refusals=0)

    def then_the_host_dies(*rounds: Round) -> Callable[[int], Round]:
        def play(number: int) -> Round:
            if number == len(rounds):
                raise HostFailed("gone")
            return rounds[number]

        return play

    assert _race.play_leg(lambda _: unseen, _race.judge_forced) == [unseen] * ROUNDS
    assert _race.play_leg(then_the_host_dies(FORCED, unseen, wrong), _race.judge_forced) == [FORCED, unseen, wrong]
    with pytest.raises(HostFailed, match="gone"):
        _race.play_leg(then_the_host_dies(FORCED, unseen), _race.judge_forced)


@pytest.mark.parametrize(
    ("version", "differs", "told"),
    [(2, {"a": False, "b": True}, _race.AS_STORED), (2, {"a": True, "b": True}, "other"), (1, {"a": False, "b": True}, "other")],
)
def test_a_fresh_read_is_held_to_the_store(version: int, differs: dict[str, bool], told: str) -> None:
    table = _reader(lambda one: {"version": version, "differs": differs[one]})
    assert table._fresh_reads("plan.md", {"a": "a", "b": "b"}, (2, "a")) == {A: told}


def test_a_fresh_read_without_a_version_is_no_answer() -> None:
    table = _reader(lambda one: {"version": None, "differs": None})
    with pytest.raises(HostFailed, match="the driver on host-a was told no version"):
        table._fresh_reads("plan.md", {"a": "a", "b": "b"}, (2, "a"))


def _reader(seen: Callable[[str], dict[str, Any]]) -> _race.Table:
    """A table whose one driver is told ``seen`` of each body."""
    bodies = {_race.content_hash(one): one for one in "ab"}
    driver = SimpleNamespace(ask=lambda _do, hash, **_: seen(bodies[hash]))
    return _race.Table(SimpleNamespace(drivers={A: driver}), None, {})


# --- the capture ------------------------------------------------------------------------


def _pcap(*packets: bytes, real: int | None = None) -> bytes:
    head = struct.pack("<4sHHiIII", b"\xd4\xc3\xb2\xa1", 2, 4, 0, 0, 262144, 1)
    return head + b"".join(struct.pack("<IIII", 0, 0, len(one), real or len(one)) + one for one in packets)


def test_a_secret_is_found_wherever_a_packet_ends() -> None:
    for secret in ("0123456789abcdef" * 4, "fedcba9876543210" * 3):
        for cut in range(len(secret) + 1):
            data = _pcap(b"POST " + secret[:cut].encode(), b"other", secret[cut:].encode() + b" HTTP")
            assert _capture.holds(data, secret), cut
        assert not _capture.holds(_pcap(secret[: _capture.PIECE - 1].encode()), secret)
        # Cut twice, so that the piece left whole begins anywhere.
        assert _capture.holds(_pcap(secret[7 : 7 + _capture.PIECE].encode()), secret)
    with pytest.raises(ValueError, match="too short"):
        _capture.holds(b"", "x" * (3 * _capture.PIECE - 1))


def test_packet_sizes_come_from_the_files_own_records() -> None:
    assert _capture.packet_sizes(_pcap(b"abc", b"de")) == [(3, 3), (2, 2)]
    assert _capture.packet_sizes(_pcap(b"abc", real=1500)) == [(3, 1500)]
    with pytest.raises(HostFailed, match="in the middle"):
        _capture.packet_sizes(_pcap(b"abcdef")[:-2])


class _Finished:
    """A capture already read back, with the handshakes it saw per coordinator."""

    def __init__(self, data: bytes, hellos: dict[tuple[str, int], int]) -> None:
        self._data, self._hellos = data, hellos

    def read(self) -> bytes:
        return self._data

    def hellos(self, address: str, port: int) -> int:
        return self._hellos[address, port]


def test_a_captures_counts_come_from_the_side_with_the_fewest_handshakes() -> None:
    secret, decoy, unseen = "0123456789abcdef" * 4, "fedcba9876543210" * 4, "ab" * 32
    sides = {("one", 1): (90, 60), ("two", 1): (59, 60)}
    capture = _Finished(_pcap(decoy.encode(), secret.encode()), {side: seen for side, (seen, _) in sides.items()})
    known = _capture.Known([decoy, unseen], [secret, unseen], {side: sent for side, (_, sent) in sides.items()})
    assert _capture.examine(capture, 3, known) == _capture.Captured(
        packets=2, shortened=0, dropped=3, decoys=1, secrets=1, hellos=59, requests=60
    )
    assert "0123" not in repr(known)


CAPTURED = _capture.Captured(packets=900, shortened=0, dropped=0, decoys=2, secrets=0, hellos=121, requests=121)


@pytest.mark.parametrize(
    ("change", "word"),
    [
        ({}, PASSED),
        ({"secrets": 1}, REFUTED),
        ({"secrets": 1, "decoys": 0, "dropped": 9}, REFUTED),
        ({"packets": 0}, CANNOT_TELL),
        ({"dropped": 1}, CANNOT_TELL),
        ({"shortened": 1}, CANNOT_TELL),
        ({"decoys": 1}, CANNOT_TELL),
        ({"decoys": 0}, CANNOT_TELL),
        ({"hellos": 120}, CANNOT_TELL),
        ({"hellos": 0, "requests": 0}, CANNOT_TELL),
    ],
)
def test_a_capture_that_shows_no_secret_must_also_show_what_crossed(change: dict[str, int], word: str) -> None:
    assert _capture.judge(replace(CAPTURED, **change)).word == word


@pytest.fixture
def tools(here: Host, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Host:
    """This machine with stand-ins for the programs a capture runs, and a way
    in that can go away while what it started stays."""
    stubs = {
        "ip": "print('192.0.2.2 dev lo src 192.0.2.1')",
        "sudo": "print('sudo: unable to resolve host', file=sys.stderr, flush=True); os.execvp(sys.argv[2], sys.argv[2:])",
        "timeout": "os.execvp(sys.argv[4], sys.argv[4:])",
        "tcpdump": f"""
def end(*_):
    open({str(tmp_path / "ended")!r}, "w").close()
    print("9 packets captured\\n3 packets dropped by kernel", file=sys.stderr)
    sys.exit()
signal.signal(signal.SIGINT, end if "deaf" not in os.environ else signal.SIG_IGN)
print("tcpdump: listening on lo", file=sys.stderr, flush=True)
time.sleep(30)""",
        "way-in": "sys.exit(subprocess.Popen(['/bin/sh', '-c', sys.argv[1]], start_new_session=True).wait())",
    }
    for name, body in stubs.items():
        path = tmp_path / "bin" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(f"#!{sys.executable}\nimport os, signal, subprocess, sys, time\n{body}\n")
        path.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
    return replace(here, prefix=Hidden(("way-in",)), address=Hidden("192.0.2.1"))


def test_a_capture_starts_behind_a_warning_and_says_what_it_dropped(tools: Host) -> None:
    capture = _capture.Capture((tools, tools))
    assert os.getpgid(capture._process.pid) != os.getpgid(0), "Ctrl-C would end the way to the host"
    assert "sudo: unable to resolve host" in tools.log.read_text()
    assert capture.stop() == 3
    capture.close()


def test_a_capture_ends_on_its_host_after_the_way_there_is_gone(tools: Host, tmp_path: Path) -> None:
    capture = _capture.Capture((tools, tools))
    capture._process.kill()
    capture._process.wait()
    assert not (tmp_path / "ended").exists()
    capture.close()
    assert _soon((tmp_path / "ended").exists)


def test_a_capture_that_does_not_end_is_a_host_that_did_not_answer(
    tools: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("deaf", "1")
    capture = _capture.Capture((tools, tools))
    monkeypatch.setattr(_capture, "_END_WITHIN_SEC", 1)
    with pytest.raises(HostFailed, match="^host-a: tcpdump did not end$"):
        capture.stop()
    capture.close()
    os.kill(int(Path(f"{capture._file}.pid").read_text()), signal.SIGKILL)


# --- the report -------------------------------------------------------------------------


def _sample() -> dict[str, Any]:
    """An invented report of a race that passed."""
    report = {
        **head("commit-race", RUN),
        "forced_overlap": _report.as_rounds([FORCED] * ROUNDS),
        "shipped_client": _report.as_rounds([CLIENT] * ROUNDS),
        "version_check_removed": {
            "label": _report.CONTROL,
            "changed": ["decide_commit_cas"],
            "rounds": _report.as_rounds([CONTROL] * ROUNDS),
        },
        "capture": asdict(CAPTURED),
    }
    return json.loads(json.dumps(report))


SAMPLES = {
    "commit-race": _sample,
    "commit-fence": lambda: fence_report(RUN),
    "dead-holder": lambda: dead_report(RUN),
}
_problems = partial(_report.problems, run=RUN, kind="commit-race")
each_kind = pytest.mark.parametrize("kind", SAMPLES)


def test_every_run_has_a_kind_of_report_and_a_sample_of_one() -> None:
    assert SAMPLES.keys() == _report.KINDS.keys() == SCENARIOS.keys()


@each_kind
def test_a_report_stands_only_for_its_own_run(kind: str) -> None:
    assert _report.problems(SAMPLES[kind](), RUN, kind) == []
    assert _report.problems(SAMPLES[kind](), "0badc0d3", kind) == [(CANNOT_TELL, "report.run is another run's")]
    for other in SAMPLES.keys() - {kind}:
        assert _report.problems(SAMPLES[other](), RUN, kind) != []


def test_a_report_of_a_race_stands_only_for_a_passing_one() -> None:
    for change, word, why in (
        (lambda r: r["forced_overlap"].pop(), CANNOT_TELL, "forced_overlap: 19 rounds"),
        (lambda r: r["shipped_client"][3].update(refusals=2), REFUTED, "shipped_client: round 4"),
        (lambda r: r["version_check_removed"].update(rounds=r["forced_overlap"]), REFUTED, "version_check_removed: "),
        (lambda r: r["capture"].update(decoys=1), CANNOT_TELL, "capture: "),
        (lambda r: r["hosts"][B].update(boot="2" * 16), CANNOT_TELL, "the hosts share one boot id"),
    ):
        report = _sample()
        change(report)
        (found,) = _problems(report)
        assert (found.word, found.why[: len(why)]) == (word, why)


def test_a_report_of_a_fence_stands_only_for_a_passing_one() -> None:
    def swap(report: dict[str, Any], leg: str, control: str) -> None:
        report[leg] = report[control]["rounds"]

    for change, word, why in (
        (lambda r: r["stopped_writer"].pop(), CANNOT_TELL, "stopped_writer: 2 rounds"),
        (lambda r: r["old_epoch"].clear(), CANNOT_TELL, "old_epoch: 0 rounds"),
        (lambda r: r["stopped_writer"][1].update(states=["T", "S"]), CANNOT_TELL, "stopped_writer: round 2"),
        (lambda r: r["old_epoch"][2]["commits"]["client"].update(counted={}), REFUTED, "old_epoch: round 3"),
        (lambda r: swap(r, "stopped_writer", "generation_check_removed"), REFUTED, "stopped_writer: round 1"),
        (lambda r: swap(r, "old_epoch", "epoch_check_removed"), REFUTED, "old_epoch: round 1"),
        (lambda r: r["generation_check_removed"].update(rounds=r["stopped_writer"]), REFUTED, "generation_check_removed: "),
        (lambda r: r["epoch_check_removed"].update(rounds=r["old_epoch"]), REFUTED, "epoch_check_removed: "),
        (lambda r: r["epoch_check_removed"].update(changed=["commit_held"]), CANNOT_TELL, "report.epoch_check_removed"),
    ):
        report = fence_report(RUN)
        change(report)
        (found,) = _report.problems(report, RUN, "commit-fence")
        assert (found.word, found.why[: len(why)]) == (word, why)


def test_a_report_of_a_dead_holder_stands_only_for_a_passing_one() -> None:
    def swap(report: dict[str, Any], leg: str, control: str) -> None:
        report[leg] = report[control]["rounds"]

    controls = {"nobody_looks": "clocks_alike", "senders_time": "second_clock_ahead", "look_up_forgets": "answer_lost"}
    for change, word, why in (
        (lambda r: r["clock_moves"].pop(), CANNOT_TELL, "clock_moves: 5 rounds"),
        (lambda r: r["clock_moves"][4].update(in_step=False), CANNOT_TELL, "clock_moves: round 5"),
        (lambda r: r["clocks_alike"].pop(), CANNOT_TELL, "clocks_alike: 2 rounds"),
        (lambda r: r.update(second_clock_ahead=r["clocks_alike"]), CANNOT_TELL, "second_clock_ahead: round 1: a clock"),
        (lambda r: r.update(second_clock_behind=r["second_clock_ahead"]), CANNOT_TELL, "second_clock_behind: round 1"),
        (lambda r: r["second_clock_behind"][2]["grants"]["live"].update(gone_ms=9), REFUTED, "second_clock_behind: round 3"),
        (lambda r: swap(r, "clocks_alike", "nobody_looks"), REFUTED, "clocks_alike: round 1"),
        (lambda r: swap(r, "second_clock_ahead", "senders_time"), REFUTED, "second_clock_ahead: round 1"),
        (lambda r: swap(r, "answer_lost", "look_up_forgets"), REFUTED, "answer_lost: round 1"),
        *((lambda r, one=one, real=real: r[one].update(rounds=r[real]), None, one) for one, real in controls.items()),
        (lambda r: r["senders_time"].update(changed=[]), CANNOT_TELL, "report.senders_time"),
        (lambda r: r["limits_ms"].update(silent_ends_by=9_000), CANNOT_TELL, "report.limits_ms.silent_ends_by"),
    ):
        report = dead_report(RUN)
        change(report)
        (found,) = _report.problems(report, RUN, "dead-holder")
        assert found.why[: len(why)] == why
        assert word in (None, found.word), found


@pytest.mark.parametrize(
    ("word", "error"), [(PASSED, None), (REFUTED, _race.Refuted), (CANNOT_TELL, _hosts.CannotTell), ("", _hosts.CannotTell)]
)
def test_a_verdict_fails_its_test_with_an_error_of_its_own(word: str, error: type[Exception] | None) -> None:
    if error is None:
        _race.settle(_race.Verdict(word, ""))
        return
    with pytest.raises(error, match="^why$"):
        _race.settle(_race.Verdict(word, "why"))


# One example of everything a report must not hold.
FORBIDDEN = (
    "203.0.113.7",
    "ip-203-0-113-7.example.internal",
    "0123456789abcdef0123456789abcdef",
    "01234567-89ab-cdef-0123-456789abcdef",
    "i-0123456789abcdef0",
    "123456789012",
    "tenant-0123456789abcdef0123456789abcdef",
    "0123456789abcdef" * 4,
    "postgresql://ccs_app@db/postgres",
    "/home/someone/.ssh/key",
    # A coordinator epoch, which is read from a clock.
    1_798_761_600,
    "1798761600",
)


def _leaves(value: Any, at: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    inner = value.items() if isinstance(value, dict) else enumerate(value[:1]) if isinstance(value, list) else None
    return [at] if inner is None else [leaf for key, one in inner for leaf in _leaves(one, (*at, key))]


@each_kind
def test_no_field_of_a_report_takes_an_address_an_id_or_a_secret(kind: str) -> None:
    leaves = _leaves(SAMPLES[kind]())
    assert len(leaves) > 40
    for leaf in leaves:
        report = SAMPLES[kind]()
        holder: Any = report
        for key in leaf[:-1]:
            holder = holder[key]
        for value in FORBIDDEN:
            holder[leaf[-1]] = value
            assert _report.problems(report, RUN, kind), (leaf, value)


def test_no_part_of_a_report_takes_more_than_it_must_hold() -> None:
    for leaf, value in ((("forced_overlap", 0, "refusals"), True), (("capture", "packets"), 900.0)):
        report = _sample()
        holder = report
        for key in leaf[:-1]:
            holder = holder[key]
        holder[leaf[-1]] = value
        assert _problems(report), (leaf, value)
    for holder in ("hosts", "capture", "version_check_removed"):
        report = _sample()
        report[holder]["note"] = 1
        assert _problems(report) == [(CANNOT_TELL, f"report.{holder} is not what it must be")]
    assert _problems({**_sample(), "note": 1}) == [(CANNOT_TELL, "report is not what it must be")]
    assert _problems([]) == [(CANNOT_TELL, "report is not what it must be")]


def test_a_misfit_is_named_by_its_place_and_never_shown() -> None:
    report = _sample()
    report["forced_overlap"][7]["stored_from"] = "203.0.113.7"
    assert _problems(report) == [(CANNOT_TELL, "report.forced_overlap[7].stored_from is not what it must be")]


def test_a_report_is_not_written_with_a_private_value_in_it() -> None:
    with pytest.raises(_hosts.CannotTell, match="must stay private"):
        _report.written(_sample(), [Hidden("not there"), Hidden("a" * 40)])
    assert json.loads(_report.written(_sample(), [Hidden("not there"), Hidden("")])) == _sample()


def test_an_id_is_blurred_differently_in_every_run() -> None:
    ids = {_report.blurred(name, "id", salt) for name in ("machine", "boot") for salt in ("one", "two")}
    assert len(ids) == 4
    assert all(re.fullmatch(r"[0-9a-f]{16}", one) for one in ids)


def test_no_report_or_capture_is_committed() -> None:
    listed = subprocess.run(["git", "ls-files", "--", "."], cwd=HERE, capture_output=True, text=True, check=True).stdout
    assert listed
    assert [name for name in listed.split() if not re.fullmatch(r"\w+\.py", name)] == []


# --- the guard on a run -----------------------------------------------------------------

MODULE = "tests.two_host.test_commit_race"
NAMES = SCENARIOS["commit-race"].must_pass
_judge = partial(TOOL["judge"], name="commit-race")


def _junit(folder: Path, cases: list[tuple[str, str, str]]) -> None:
    body = "".join(f'<testcase classname="{module}" name="{name}">{inner}</testcase>' for module, name, inner in cases)
    (folder / "junit.xml").write_text(f"<testsuites><testsuite>{body}</testsuite></testsuites>")


def _passing(folder: Path, kind: str = "commit-race") -> list[tuple[str, str, str]]:
    (folder / "report.json").write_text(json.dumps(SAMPLES[kind]()))
    module = SCENARIOS[kind].file.removesuffix(".py").replace("/", ".")
    return [(module, name, "") for name in SCENARIOS[kind].must_pass]


@each_kind
def test_guard_passes_a_whole_run_and_only_as_what_it_was(kind: str, tmp_path: Path) -> None:
    _junit(tmp_path, _passing(tmp_path, kind))
    assert TOOL["judge"](tmp_path, RUN, kind) == (0, [])
    for other in SCENARIOS.keys() - {kind}:
        assert TOOL["judge"](tmp_path, RUN, other)[0] == 2


def test_guard_fails_empty_run(tmp_path: Path) -> None:
    _passing(tmp_path)
    assert _judge(tmp_path, RUN)[0] == 2
    _junit(tmp_path, [])
    assert _judge(tmp_path, RUN)[0] == 2
    (tmp_path / "junit.xml").write_text("<testsuites")
    assert _judge(tmp_path, RUN)[0] == 2


def _instead(inner: str) -> Callable[..., Any]:
    """The first test with something else inside its report."""
    return lambda cases: [(*cases[0][:2], inner), *cases[1:]]


@pytest.mark.parametrize(
    ("spoil", "code", "wrong"),
    [
        (lambda cases: cases[1:], 2, f"{NAMES[0]}: missing"),
        (lambda cases: [*cases, cases[2]], 2, f"{NAMES[2]}: passed and passed"),
        (_instead('<skipped type="pytest.skip" message="x"/>'), 2, f"{NAMES[0]}: skipped"),
        (_instead('<error message="203.0.113.7"/>'), 2, f"{NAMES[0]}: errored"),
        (_instead('<failure message="203.0.113.7"/>'), 1, f"{NAMES[0]}: failed"),
        (_instead('<failure message="tests.two_host._race.Refuted: round 1"/>'), 1, f"{NAMES[0]}: failed"),
        (_instead('<failure message="tests.two_host._hosts.CannotTell: round 1"/>'), 2, f"{NAMES[0]}: cannot tell"),
        (_instead('<failure message="tests.two_host._hosts.HostFailed: gone"/>'), 2, f"{NAMES[0]}: cannot tell"),
        (_instead('<failure message="tests.two_host._hosts.Refused: stops"/>'), 2, f"{NAMES[0]}: cannot tell"),
        (lambda cases: [*cases, ("", MODULE, '<error message="x"/>')], 2, f"{MODULE}: not a test"),
        (lambda cases: [*cases, (MODULE, "test_new", "")], 2, "test_new: not a test"),
        (lambda cases: [("tests.two_host.test_runner", *cases[0][1:]), *cases[1:]], 2, f"{NAMES[0]}: missing"),
    ],
    ids=[
        "missing", "twice", "skipped", "errored", "failed", "refuted", "cannot-tell", "no-answer", "refused",
        "no-class", "unlisted", "another-file",
    ],
)
def test_guard_refuses_a_run_with_one_test_wrong(
    spoil: Callable[..., Any], code: int, wrong: str, tmp_path: Path
) -> None:
    _junit(tmp_path, spoil(_passing(tmp_path)))
    got, found = _judge(tmp_path, RUN)
    assert (got, found[0][: len(wrong)]) == (code, wrong)
    assert "203.0.113.7" not in " ".join(found)


def test_guard_refuses_a_run_without_its_own_report(tmp_path: Path) -> None:
    _junit(tmp_path, _passing(tmp_path))
    assert _judge(tmp_path, "0badc0d3") == (2, ["cannot tell: report.run is another run's"])
    report = _sample()
    report["forced_overlap"][0]["refusals"] = 2
    (tmp_path / "report.json").write_text(json.dumps(report))
    assert _judge(tmp_path, RUN)[0] == 1
    (tmp_path / "report.json").unlink()
    assert _judge(tmp_path, RUN) == (2, ["cannot tell: the run left no report"])


@each_kind
def test_guard_lists_every_test_of_the_file(kind: str) -> None:
    tree = ast.parse((REPO_ROOT / SCENARIOS[kind].file).read_text())
    tests = [node.name for node in tree.body if isinstance(node, ast.FunctionDef) and node.name.startswith("test")]
    assert tuple(tests) == SCENARIOS[kind].must_pass


@pytest.mark.parametrize(
    ("kind", "clause"),
    [
        ("commit-race", "one-commit-wins-between-two-machines"),
        ("commit-fence", "a-late-commit-from-another-machine-is-refused"),
        ("dead-holder", "a-dead-writers-grant-is-taken-back-from-another-machine"),
    ],
)
def test_one_machine_never_passes(kind: str, clause: str, tmp_path: Path) -> None:
    """Without a second host the real file skips, says what is not proved, and the guard is red."""
    file, names = SCENARIOS[kind]
    child = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-rs", "-n", "0", "-p", "no:cacheprovider", "--color=no"]
        + [f"--junitxml={tmp_path / 'junit.xml'}", file],
        cwd=REPO_ROOT,
        env={"PATH": "/usr/bin:/bin", "PYTHONPATH": str(REPO_ROOT / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert f"{len(names)} skipped" in child.stdout, child.stdout + child.stderr
    assert f"EXEMPT [{clause}]" in child.stdout
    assert f"With two machines: tools/run_two_host.py {kind}" in child.stdout
    code, found = TOOL["judge"](tmp_path, RUN, kind)
    assert code == 2
    assert found[: len(names)] == [f"{name}: skipped" for name in names]


def test_the_command_refuses_a_run_it_could_not_vouch_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    main, names = TOOL["main"], TOOL["main"].__globals__
    monkeypatch.setitem(names, "play", lambda *_: pytest.fail("nothing may run"))
    monkeypatch.setitem(names, "clean_commit", lambda: "a" * 40)
    monkeypatch.delenv("CCS_TWO_HOST_PEER", raising=False)
    assert main(["--dir", str(tmp_path)]) == 2
    monkeypatch.setenv("CCS_TWO_HOST_PEER", "second")
    assert main(["--dir", str(REPO_ROOT / "tests" / "two_host" / "out")]) == 2
    (tmp_path / "agents.log").touch()
    assert main(["--dir", str(tmp_path)]) == 2
    for reports in (REPO_ROOT / "tests" / "two_host", tmp_path / "missing"):
        assert main(["--dir", str(tmp_path / "new"), "--report-to", str(reports)]) == 2

    def dirty() -> str:
        raise Refused("the checkout has changes")

    monkeypatch.setitem(names, "clean_commit", dirty)
    assert main(["--dir", str(tmp_path / "new")]) == 2
    said = capsys.readouterr().out.splitlines()
    assert [line.partition(": ")[0] for line in said] == ["CANNOT TELL"] * 6


@each_kind
def test_a_report_leaves_the_runs_directory_only_after_a_pass(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    main, names = TOOL["main"], TOOL["main"].__globals__
    kept = tmp_path / "kept"
    kept.mkdir()

    asked = [] if kind == "commit-race" else [kind]

    def play(folder: Path, run: str, file: str, *, whole: bool) -> None:
        assert file == SCENARIOS[kind].file
        cases = _passing(folder, kind)
        (folder / "report.json").write_text(json.dumps({**SAMPLES[kind](), "run": run}))
        _junit(folder, cases if whole else cases[1:])

    monkeypatch.setenv("CCS_TWO_HOST_PEER", "second")
    monkeypatch.setitem(names, "clean_commit", lambda: "a" * 40)
    monkeypatch.setitem(names, "play", partial(play, whole=False))
    (tmp_path / "one").mkdir(mode=0o755)
    assert main([*asked, "--dir", str(tmp_path / "one"), "--report-to", str(kept)]) == 2
    assert list(kept.iterdir()) == []
    assert (tmp_path / "one").stat().st_mode & 0o777 == 0o700
    monkeypatch.setitem(names, "play", partial(play, whole=True))
    assert main([*asked, "--dir", str(tmp_path / "two"), "--report-to", str(kept)]) == 0
    (report,) = kept.iterdir()
    assert re.fullmatch(rf"{kind}-2026-12-29-[0-9a-f]{{8}}\.json", report.name)


@pytest.mark.parametrize("sent", [signal.SIGINT, signal.SIGTERM])
def test_an_interrupted_run_still_cleans_up(sent: signal.Signals, tmp_path: Path) -> None:
    """Ctrl-C reaches the command and pytest alike, SIGTERM only the command."""
    (tmp_path / "test_slow.py").write_text(
        "import pathlib, pytest, time\n"
        "HERE = pathlib.Path(__file__).parent\n"
        "@pytest.fixture\n"
        "def host():\n"
        "    yield\n"
        "    time.sleep(1)\n"
        "    (HERE / 'cleaned').touch()\n"
        # Not in the fixture: before its yield is over there is nothing to clean up.
        "def test_slow(host):\n"
        "    (HERE / 'started').touch()\n"
        # In short steps: a signal that comes just before a sleep does not end it.
        "    for _ in range(600): time.sleep(0.1)\n"
    )
    (tmp_path / "drive.py").write_text(
        "import pathlib, runpy, signal\n"
        "signal.signal(signal.SIGINT, signal.SIG_IGN)  # as in a script's background job\n"
        f"play = runpy.run_path({str(REPO_ROOT / 'tools' / 'run_two_host.py')!r})['play']\n"
        f"play(pathlib.Path({str(tmp_path)!r}), 'run', {str(tmp_path / 'test_slow.py')!r})\n"
    )
    driver = subprocess.Popen([sys.executable, str(tmp_path / "drive.py")], start_new_session=True)
    try:
        assert _soon((tmp_path / "started").exists)
        (os.killpg if sent == signal.SIGINT else os.kill)(driver.pid, sent)
        assert driver.wait(30) == 0
    finally:
        driver.kill()
        driver.wait()
    assert (tmp_path / "cleaned").exists()
