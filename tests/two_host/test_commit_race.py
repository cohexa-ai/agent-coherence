# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Two machines commit to one file at the same moment, on one Postgres store.

One coordinator runs on each machine and both log in to one database on the
first. The test requires one commit to win, the other to be told
``version_mismatch`` and the store to hold the winner's content. It then
requires the same race to lose a write on a store whose version check was
removed: a race that cannot fail shows nothing.

More than one coordinator on a tenant is NOT supported, and nothing here
claims that it works. The test sets it up by hand to reach the store's own
arbitration. It says nothing about a lost machine, a cut link or a second
database.

CI never runs it: every test here skips without a second machine. An operator
runs it with ``tools/run_two_host.py``, which also judges the run. ``_run.py``
says what the hosts need. Here the first one also needs ``tcpdump`` with
password-free ``sudo``, and a run that is killed leaves that running too.
"""

from __future__ import annotations

import secrets
from collections.abc import Iterator
from dataclasses import asdict

import pytest

from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.conformance._pg_races import VERSION_LEG, decision_without
from tests.two_host import _capture, _report
from tests.two_host._hosts import Agent, Hidden, check_time_left
from tests.two_host._race import Table, judge_client, judge_control, judge_forced, judge_leg, play_leg, settle
from tests.two_host._run import LEG_SEC, Run, needs_two_machines
from tests.two_host._setup import Pair, changed_functions, execute, provision, running_pair

pytestmark = needs_two_machines(
    "commit-race",
    "one-commit-wins-between-two-machines",
    ", and more than one coordinator on a tenant is not supported",
)


@pytest.fixture(scope="module")
def capture(run: Run) -> Iterator[_capture.Capture]:
    capture = _capture.Capture(run.hosts)
    try:
        yield capture
    finally:
        capture.close()


@pytest.fixture(scope="module")
def pair(run: Run, server: tuple[Agent, Hidden], capture: _capture.Capture) -> Iterator[Pair]:
    """The coordinators and drivers of the real store. The capture is already
    running when they start, so it holds every login too."""
    store = provision(*server)
    with running_pair(run.hosts, store, tls=True) as running:
        yield running


@pytest.fixture(scope="module")
def clients(run: Run, pair: Pair) -> dict[str, Agent]:
    """The shipped client on each host, on the other host's coordinator."""
    first, second = run.hosts
    return {on.label: pair.client(on, "volume", at) for on, at in ((first, second), (second, first))}


@pytest.fixture(scope="module")
def decoys() -> tuple[str, str]:
    """Two bearers made up for this run and sent in the clear, to prove that the capture would hold a real one."""
    return secrets.token_hex(32), secrets.token_hex(32)


def _table(run: Run, pair: Pair, owner: Agent) -> Table:
    check_time_left(run.hosts, LEG_SEC)
    return Table(pair, owner, {host.label: host.address.reveal() for host in run.hosts})


def _send_in_the_clear(run: Run, pair: Pair, bearer: str) -> None:
    assert pair.drivers[run.hosts[1].label].ask("decoy", bearer=bearer) == {"sent": True}


def test_two_machines_run_the_commits_code(run: Run) -> None:
    """The fixture refuses anything else. This writes down which two they were."""
    run.write_down_the_hosts()


def test_both_coordinators_serve_the_store_and_a_copied_pin_is_refused(run: Run, pair: Pair) -> None:
    assert [driver.ask("status")["backend"] for driver in pair.drivers.values()] == ["postgres", "postgres"]
    copied = pair.serve(run.hosts[1], "copied", first=pair.pin, copied=True)
    assert copied.hello["refused"] == "workspace_moved"


def test_one_commit_wins_and_the_other_is_told_version_mismatch(
    run: Run, pair: Pair, server: tuple[Agent, Hidden], decoys: tuple[str, str]
) -> None:
    owner, schema = server[0], pair.store.schema
    assert changed_functions(owner, schema) == set()
    _send_in_the_clear(run, pair, decoys[0])
    table = _table(run, pair, owner)

    rounds = play_leg(lambda number: table.forced(f"docs/plans/forced-{number}.md"), judge_forced)

    run.report["forced_overlap"] = _report.as_rounds(rounds)
    settle(judge_leg(rounds, judge_forced))
    assert changed_functions(owner, schema) == set()


def test_the_shipped_client_is_told_the_same(
    run: Run, pair: Pair, server: tuple[Agent, Hidden], clients: dict[str, Agent]
) -> None:
    table = _table(run, pair, server[0])

    rounds = play_leg(lambda number: table.with_client(f"docs/plans/client-{number}.md", clients), judge_client)

    run.report["shipped_client"] = _report.as_rounds(rounds)
    settle(judge_leg(rounds, judge_client))


def _requests(run: Run, pair: Pair, clients: dict[str, Agent]) -> dict[tuple[str, int], int]:
    """How many requests each coordinator's clients on the other host counted."""
    sent = {
        label: sum(agent.ask("requests")["requests"] for agent in (pair.drivers[label], clients[label]))
        for label in _report.HOSTS
    }
    return {
        (at.address.reveal(), pair.coordinators[at.label].hello["port"]): sent[on.label]
        for on, at in (run.hosts, run.hosts[::-1])
    }


def test_no_secret_crosses_the_link_in_the_clear(
    run: Run, pair: Pair, clients: dict[str, Agent], capture: _capture.Capture, decoys: tuple[str, str]
) -> None:
    """The coordinators' bearer secrets, and the password both log in to the store with."""
    _send_in_the_clear(run, pair, decoys[1])
    dropped, requests = capture.stop(), _requests(run, pair, clients)
    real = [*(coordinator.hello["secret"] for coordinator in pair.coordinators.values()), pair.store.password]
    run.private += [*real, Hidden(pair.pin["tenant"]), Hidden(pair.pin["store"])]
    known = _capture.Known(decoys, [one.reveal() for one in real], requests)

    seen = _capture.examine(capture, dropped, known)

    run.report["capture"] = asdict(seen)
    settle(_capture.judge(seen))


def test_negative_control_loses_a_write_without_the_version_check(run: Run, server: tuple[Agent, Hidden]) -> None:
    owner, _ = server
    store = provision(*server)
    execute(owner, decision_without(VERSION_LEG, store.schema))
    changed = changed_functions(owner, store.schema)
    assert changed == {DECIDE_FUNCTION}
    with running_pair(run.hosts, store, tls=True) as weakened:
        table = _table(run, weakened, owner)

        rounds = play_leg(lambda number: table.forced(f"docs/plans/control-{number}.md"), judge_control)

    control = {"label": _report.CONTROL, "changed": sorted(changed), "rounds": _report.as_rounds(rounds)}
    run.report["version_check_removed"] = control
    settle(judge_leg(rounds, judge_control))


def test_the_report_is_written(run: Run) -> None:
    run.write_the_report("commit-race")
