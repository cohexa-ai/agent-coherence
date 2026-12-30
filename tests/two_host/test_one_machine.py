# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The commit race of ``test_commit_race.py`` and the commit fence of
``test_commit_fence.py`` on one machine, against the Postgres server in
``CCS_TEST_PG_DSN``. One machine shows nothing about two.

For the race, two coordinators run as two processes with a root each, on one tenant. That is
not a supported setup. What this
holds is the code of the race itself: that the second root can join the
tenant, that both commits are seen to overlap, and that the same round loses a
write once the store's version check is gone.

For the fence, one coordinator serves its clients over TLS at this machine's
own address, as it would another machine's: on loopback a commit need not name
a coordinator epoch, and over plain http the shipped client names none.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.conformance._pg_races import FENCE_LEG, VERSION_LEG, decision_without, function_without_epoch_check
from tests.coordinator._pg_app_role import app_role_store, owner_dsn
from tests.two_host import _fence
from tests.two_host._agent import own_address
from tests.two_host._hosts import Agent, Hidden, Host
from tests.two_host._race import PASSED, Table, Verdict, judge_client, judge_control, judge_forced, judge_leg
from tests.two_host._setup import Pair, Store, changed_functions, execute, mint, running_one, running_pair

pytestmark = pytest.mark.real_substrate

ROUNDS = 5
# Short enough for one machine, where nothing between a sign of life and the stop takes long.
WINDOW_SEC = 3
AS_IT_MUST = Verdict(PASSED, "")


@contextmanager
def _owner(host: Host, dsn: str) -> Iterator[Agent]:
    owner = Agent(host, "hold", owner=dsn)
    try:
        yield owner
    finally:
        owner.close()


@pytest.fixture
def store(tmp_path: Path) -> Iterator[tuple[tuple[Host, Host], Store, Agent]]:
    """This machine as two hosts, one fresh store, and its owner."""
    dsn = owner_dsn()
    if sys.platform != "linux":
        pytest.skip("a Postgres-backed coordinator needs a workspace disk that folds no names (Linux)")
    first, second = (
        Host(label, tmp_path / "agents.log", python=sys.executable, folder=str(tmp_path / label))
        for label in ("host-a", "host-b")
    )
    with app_role_store(dsn) as roles, _owner(first, dsn) as owner:
        yield (first, second), Store(roles.schema, Hidden(roles.url(connect_timeout="10") + "&")), owner


@pytest.fixture
def pair(store: tuple[tuple[Host, Host], Store, Agent]) -> Iterator[tuple[Pair, Agent]]:
    """Two roots of this machine on one fresh store, and its owner."""
    hosts, fresh, owner = store
    with running_pair(hosts, fresh, tls=False) as running:
        yield running, owner


@contextmanager
def _fenced(store: tuple[tuple[Host, Host], Store, Agent], window: int = _fence.SHIPPED_WINDOW_SEC) -> Iterator[_fence.Table]:
    """One coordinator at this machine's own address, where a holder that says
    nothing for ``window`` seconds loses its grant."""
    first, second = (replace(host, address=Hidden(own_address())) for host in store[0])
    for host in (first, second):
        Path(host.folder).mkdir()
    mint((first, second))
    with running_one((first, second), store[1], **_fence.limits(window)) as one:
        yield _fence.Table(one, store[2], window)


def _table(pair: Pair, owner: Agent) -> Table:
    """Both coordinators reach the store over the owner's own way in."""
    ((address,),) = execute(owner, "SELECT host(inet_client_addr())")
    return Table(pair, owner, {host.label: address for host in pair.hosts})


def test_the_second_root_joins_the_tenant_and_a_copied_pin_is_refused(pair: tuple[Pair, Agent]) -> None:
    running, owner = pair
    first, second = (running.coordinators[host.label] for host in running.hosts)

    assert (first.hello["outcome"], second.hello["outcome"]) == ("bound", "bound")
    pins = first.hello["pin"].reveal(), second.hello["pin"].reveal()
    assert all(pins[0][name] == pins[1][name] for name in ("tenant", "store"))
    assert pins[0]["root"] != pins[1]["root"]
    assert [driver.ask("status")["backend"] for driver in running.drivers.values()] == ["postgres", "postgres"]
    copied = running.serve(running.hosts[1], "copied", first=running.pin, copied=True)
    assert copied.hello["refused"] == "workspace_moved"
    assert changed_functions(owner, running.store.schema) == set()


def test_one_commit_wins_and_the_other_is_told_version_mismatch(pair: tuple[Pair, Agent]) -> None:
    table = _table(*pair)

    rounds = [table.forced(f"docs/plans/forced-{number}.md") for number in range(ROUNDS)]

    assert judge_leg(rounds, judge_forced, ROUNDS).word == PASSED, rounds


def test_the_shipped_client_is_told_the_same(pair: tuple[Pair, Agent]) -> None:
    running, owner = pair
    first, second = running.hosts
    clients = {on.label: running.client(on, "volume", at) for on, at in ((first, second), (second, first))}
    table = _table(running, owner)

    rounds = [table.with_client(f"docs/plans/client-{number}.md", clients) for number in range(ROUNDS)]

    assert judge_leg(rounds, judge_client, ROUNDS).word == PASSED, rounds


def test_negative_control_loses_a_write_without_the_version_check(pair: tuple[Pair, Agent]) -> None:
    running, owner = pair
    execute(owner, decision_without(VERSION_LEG, running.store.schema))
    assert changed_functions(owner, running.store.schema) == {DECIDE_FUNCTION}
    table = _table(running, owner)

    rounds = [table.forced(f"docs/plans/control-{number}.md") for number in range(ROUNDS)]

    assert judge_leg(rounds, judge_control, ROUNDS).word == PASSED, rounds
    assert judge_leg(rounds, judge_forced, ROUNDS).word != PASSED


def test_a_stopped_writers_late_commits_are_refused(store: tuple[tuple[Host, Host], Store, Agent]) -> None:
    with _fenced(store, WINDOW_SEC) as table:
        played = table.stopped(0)

    assert _fence.judge_stopped(played) == AS_IT_MUST, played
    assert changed_functions(store[2], store[1].schema) == set()


def test_an_old_epochs_late_commits_are_refused(store: tuple[tuple[Host, Host], Store, Agent]) -> None:
    with _fenced(store) as table:
        played = table.advanced(0)

    assert _fence.judge_advanced(played) == AS_IT_MUST, played
    assert changed_functions(store[2], store[1].schema) == set()


def test_negative_control_lets_a_stopped_writer_in_without_the_generation_check(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    execute(store[2], decision_without(FENCE_LEG, store[1].schema))
    assert changed_functions(store[2], store[1].schema) == {DECIDE_FUNCTION}
    with _fenced(store, WINDOW_SEC) as table:
        played = table.stopped(0)

    assert _fence.judge_stopped_control(played) == AS_IT_MUST, played
    assert _fence.judge_stopped(played).word != PASSED


def test_negative_control_lets_an_old_epoch_in_without_the_epoch_check(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    for name in _fence.EPOCH_CHECKED_IN:
        execute(store[2], function_without_epoch_check(name, store[1].schema))
    assert changed_functions(store[2], store[1].schema) == set(_fence.EPOCH_CHECKED_IN)
    with _fenced(store) as table:
        played = table.advanced(0)

    assert _fence.judge_advanced_control(played) == AS_IT_MUST, played
    assert _fence.judge_advanced(played).word != PASSED
