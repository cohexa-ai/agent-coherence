# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Run one of the two-host tests, and judge the run.

    commit-race   tests/two_host/test_commit_race.py, without a name too
    commit-fence  tests/two_host/test_commit_fence.py
    dead-holder   tests/two_host/test_dead_holder.py

A pytest exit of 0 proves nothing here: without a second host every test
skips. So this reads the run's own JUnit report and requires every test that
SCENARIOS lists to have passed, then judges the report the tests wrote. Both come
from a directory that is new for each run, so an earlier run cannot stand in.

Usage (``tests/two_host/_run.py`` says what the hosts need)::

    CCS_TWO_HOST_FIRST=<name> CCS_TWO_HOST_PEER=<name> \\
        python3 tools/run_two_host.py [NAME] [--dir DIR] [--report-to DIR]

``--dir`` is where everything the run writes goes. It must be empty or new,
and outside the checkout, since it holds addresses. Nothing in it is meant to
be shared. ``--report-to`` is a directory, outside the checkout too, that a
report is copied to after a run that passed; without it the report stays where
it is.

Prints one verdict, where the run is kept and what is wrong with it. What the
tests printed is in ``pytest.log`` there, and what the hosts complained about in
``agents.log``.

    exit 0  PASS         every test passed and the report stands
    exit 1  FAIL         a test failed on what it saw
    exit 2  CANNOT TELL  anything else: a host that did not answer, a test that
                         did not run, a report that does not stand
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
from collections.abc import Iterable
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(REPO_ROOT), str(REPO_ROOT / "src")]

from tests.two_host import _report  # noqa: E402 - the path comes first
from tests.two_host._hosts import CannotTell, HostFailed, Refused, clean_commit  # noqa: E402
from tests.two_host._race import CANNOT_TELL, REFUTED, Verdict  # noqa: E402

EXIT_PASS, EXIT_FAIL, EXIT_CANNOT_TELL = 0, 1, 2
UNTOLD = (CannotTell, HostFailed, Refused)
# A longer traceback would show the arguments of each call, addresses included.
PYTEST = ("-m", "pytest", "-v", "-rs", "--tb=short", "-n", "0", "-p", "no:cacheprovider")


class Scenario(NamedTuple):
    """One file, and every test in it. The runner's own tests hold the list to the file."""

    file: str
    must_pass: tuple[str, ...]


# By the name of the report that each one leaves.
SCENARIOS = {
    "commit-race": Scenario(
        "tests/two_host/test_commit_race.py",
        (
            "test_two_machines_run_the_commits_code",
            "test_both_coordinators_serve_the_store_and_a_copied_pin_is_refused",
            "test_one_commit_wins_and_the_other_is_told_version_mismatch",
            "test_the_shipped_client_is_told_the_same",
            "test_no_secret_crosses_the_link_in_the_clear",
            "test_negative_control_loses_a_write_without_the_version_check",
            "test_the_report_is_written",
        ),
    ),
    "commit-fence": Scenario(
        "tests/two_host/test_commit_fence.py",
        (
            "test_two_machines_run_the_commits_code",
            "test_a_stopped_writers_late_commits_are_refused",
            "test_an_old_epochs_late_commits_are_refused",
            "test_negative_control_lets_a_stopped_writer_in_without_the_generation_check",
            "test_negative_control_lets_an_old_epoch_in_without_the_epoch_check",
            "test_the_report_is_written",
        ),
    ),
    "dead-holder": Scenario(
        "tests/two_host/test_dead_holder.py",
        (
            "test_two_machines_run_the_commits_code",
            "test_a_killed_writers_grants_are_taken_back_by_the_other_coordinator",
            "test_no_live_grant_ends_early_with_the_clocks_apart",
            "test_a_dead_grant_is_still_taken_back_with_the_clocks_apart",
            "test_a_commit_whose_answer_is_lost_is_still_told_as_a_win",
            "test_negative_control_keeps_a_dead_grant_when_nobody_looks_for_silent_holders",
            "test_negative_control_ends_a_live_grant_early_and_keeps_a_dead_one_by_the_senders_clock",
            "test_negative_control_refuses_a_commit_that_landed_when_the_look_up_forgets_it",
            "test_every_move_of_the_clock_was_undone",
            "test_the_report_is_written",
        ),
    ),
}


def _junit() -> ModuleType:
    """The reader of JUnit reports that the Real Postgres job's guard uses."""
    spec = importlib.util.spec_from_file_location("real_postgres_guard", REPO_ROOT / "tools" / "real_postgres_guard.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _word(outcome: str, message: str) -> str:
    """A test's outcome, where one that failed only because nothing could be
    told is not a failure."""
    if outcome == "failed" and any(message.startswith(f"{kind.__module__}.{kind.__name__}:") for kind in UNTOLD):
        return CANNOT_TELL
    return outcome


def unproved(reports: Iterable[tuple[tuple[str, str], str]], scenario: Scenario) -> list[tuple[str, str]]:
    """The tests that keep a run from proving anything, each with what happened
    to it, given every (classname, name) in the run's report with its outcome."""
    module = scenario.file.removesuffix(".py").replace("/", ".")
    seen: dict[tuple[str, str], list[str]] = {(module, name): [] for name in scenario.must_pass}
    strangers = []
    for key, outcome in reports:
        if key in seen:
            seen[key].append(outcome)
        else:
            strangers.append((key[1], "not a test this run must pass"))
    wrong = [(name, " and ".join(got) or "missing") for (_, name), got in seen.items() if got != ["passed"]]
    return wrong + strangers


def judge(folder: Path, run: str, name: str) -> tuple[int, list[str]]:
    """The exit code for a finished run of the named scenario, and what is wrong with it."""
    junit = _junit()
    try:
        reports = junit.read_reports(folder / "junit.xml")
    except junit.CannotTell:
        return EXIT_CANNOT_TELL, ["the run left no JUnit report with tests in it"]
    wrong = unproved([(one.key, _word(one.outcome, one.message)) for one in reports], SCENARIOS[name])
    try:
        found = _report.problems(json.loads((folder / "report.json").read_text()), run, name)
    except (OSError, ValueError):
        found = [Verdict(CANNOT_TELL, "the run left no report")]
    lines = [f"{test}: {word}" for test, word in wrong] + [f"{one.word}: {one.why}" for one in found]
    if any("failed" in word for _, word in wrong) or any(one.word == REFUTED for one in found):
        return EXIT_FAIL, lines
    return (EXIT_CANNOT_TELL if lines else EXIT_PASS), lines


def private_folder(asked: Path | None) -> Path:
    """A directory for one run: outside the checkout, and empty."""
    folder = (asked or Path(tempfile.mkdtemp(prefix="two-host-"))).resolve()
    if folder.is_relative_to(REPO_ROOT):
        raise Refused("--dir is inside the checkout")
    folder.mkdir(parents=True, exist_ok=True)
    if any(folder.iterdir()):
        raise Refused("--dir is not empty")
    folder.chmod(0o700)
    return folder


def play(folder: Path, run: str, file: str) -> None:
    """Run the tests, and wait for them after a Ctrl-C too: pytest gets it as
    well, and then still has both hosts to clean up."""
    env = {**os.environ, "CCS_TWO_HOST_DIR": str(folder), "CCS_TWO_HOST_RUN": run, "PYTEST_ADDOPTS": ""}
    command = [sys.executable, *PYTEST, f"--junitxml={folder / 'junit.xml'}", file]
    with (folder / "pytest.log").open("wb") as log:
        # A handler, not SIG_IGN: pytest would inherit that, and then nothing could end it in order.
        signal.signal(signal.SIGINT, lambda *_: None)
        tests = subprocess.Popen(command, cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        signal.signal(signal.SIGTERM, lambda *_: tests.send_signal(signal.SIGINT))
        tests.wait()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run one of the two-host tests, and judge the run.")
    which = "Which one; commit-race without a name."
    parser.add_argument("scenario", nargs="?", choices=SCENARIOS, default="commit-race", help=which)
    parser.add_argument("--dir", type=Path, help="Where the run writes; empty or new, outside the checkout.")
    parser.add_argument("--report-to", type=Path, help="Where to copy the report of a run that passed.")
    args = parser.parse_args(argv)
    run = secrets.token_hex(4)
    try:
        if not os.environ.get("CCS_TWO_HOST_PEER"):
            raise Refused("set CCS_TWO_HOST_PEER to the second host's SSH name")
        if args.report_to and (args.report_to.resolve().is_relative_to(REPO_ROOT) or not args.report_to.is_dir()):
            raise Refused("--report-to is not a directory outside the checkout")
        clean_commit()
        folder = private_folder(args.dir)
    except Refused as refused:
        print(f"CANNOT TELL: {refused}")
        return EXIT_CANNOT_TELL
    play(folder, run, SCENARIOS[args.scenario].file)
    code, wrong = judge(folder, run, args.scenario)
    word = {EXIT_PASS: "PASS", EXIT_FAIL: "FAIL"}.get(code, "CANNOT TELL")
    print(f"{word}: {args.scenario}, run {run}, kept in {folder}")
    print("\n".join(f"  {line}" for line in wrong), end="\n" if wrong else "")
    if code == EXIT_PASS and args.report_to:
        date = json.loads((folder / "report.json").read_text())["date"]
        shutil.copyfile(folder / "report.json", args.report_to / f"{args.scenario}-{date}-{run}.json")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
