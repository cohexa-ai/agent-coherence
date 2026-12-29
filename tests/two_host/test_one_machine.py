# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The commit race of ``test_commit_race.py`` on one machine, against the
Postgres server in ``CCS_TEST_PG_DSN``.

Two coordinators run as two processes with a root each, on one tenant. That is
not a supported setup, and one machine shows nothing about two. What this
holds is the code of the race itself: that the second root can join the
tenant, that both commits are seen to overlap, and that the same round loses a
write once the store's version check is gone.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.conformance._pg_races import VERSION_LEG, decision_without
from tests.coordinator._pg_app_role import app_role_store, owner_dsn
from tests.two_host._hosts import Agent, Hidden, Host
from tests.two_host._race import PASSED, Table, judge_client, judge_control, judge_forced, judge_leg
from tests.two_host._setup import Pair, Store, changed_functions, execute, running_pair

pytestmark = pytest.mark.real_substrate

ROUNDS = 5


@contextmanager
def _owner(host: Host, dsn: str) -> Iterator[Agent]:
    owner = Agent(host, "hold", owner=dsn)
    try:
        yield owner
    finally:
        owner.close()


@pytest.fixture
def pair(tmp_path: Path) -> Iterator[tuple[Pair, Agent]]:
    """Two roots of this machine on one fresh store, and its owner."""
    dsn = owner_dsn()
    if sys.platform != "linux":
        pytest.skip("a Postgres-backed coordinator needs a workspace disk that folds no names (Linux)")
    hosts = tuple(
        Host(label, tmp_path / "agents.log", python=sys.executable, folder=str(tmp_path / label))
        for label in ("host-a", "host-b")
    )
    with app_role_store(dsn) as roles, _owner(hosts[0], dsn) as owner:
        url = roles.url(connect_timeout="10") + "&"
        with running_pair(hosts, Store(roles.schema, Hidden(url)), tls=False) as running:
            yield running, owner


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
