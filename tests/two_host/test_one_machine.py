# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The commit race of ``test_commit_race.py``, the commit fence of
``test_commit_fence.py`` and the dead holder of ``test_dead_holder.py`` on one
machine, against the Postgres server in ``CCS_TEST_PG_DSN``. One machine shows
nothing about two.

For the race, two coordinators run as two processes with a root each, on one tenant. That is
not a supported setup. What this
holds is the code of the race itself: that the second root can join the
tenant, that both commits are seen to overlap, and that the same round loses a
write once the store's version check is gone.

For the fence, one coordinator serves its clients over TLS at this machine's
own address, as it would another machine's: on loopback a commit need not name
a coordinator epoch, and over plain http the shipped client names none.

For the dead holder, two coordinators serve their clients in that way. A
writer and its coordinator are ended with SIGKILL, and the other coordinator
takes the grants back. No test moves this machine's clock: a coordinator whose
clock is to be wrong gets a wrong one in its own process.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.conformance._pg_races import (
    FENCE_LEG,
    VERSION_LEG,
    decision_without,
    function_without_epoch_check,
    look_up_that_forgets,
    signs_of_life_in_the_senders_time,
)
from tests.coordinator._pg_app_role import app_role_store, owner_dsn
from tests.two_host import _dead_holder, _fence, _lost_answer
from tests.two_host._agent import own_address
from tests.two_host._dead_holder import APART_SEC, Leg, Limits, apart
from tests.two_host._hosts import Agent, Hidden, Host
from tests.two_host._race import PASSED, REFUTED, Table, Verdict, judge_client, judge_control, judge_forced, judge_leg
from tests.two_host._setup import (
    Coordinators,
    Pair,
    Store,
    changed_functions,
    execute,
    mint,
    running_one,
    running_pair,
)

pytestmark = pytest.mark.real_substrate

ROUNDS = 5
# Short enough for one machine, where nothing between a sign of life and the stop takes long.
WINDOW_SEC = 3
AS_IT_MUST = Verdict(PASSED, "")
# More to spare than on two machines: a busy one can keep a sweep waiting for a second.
LIMITS = Limits(silence=3, sweep=0.3, hold=9, spare=2)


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


def _at_own_address(hosts: tuple[Host, Host]) -> tuple[Host, Host]:
    """The same two hosts, whose coordinators serve over TLS at this machine's own address."""
    first, second = (replace(host, address=Hidden(own_address())) for host in hosts)
    for host in (first, second):
        Path(host.folder).mkdir()
    mint((first, second))
    return first, second


@contextmanager
def _fenced(store: tuple[tuple[Host, Host], Store, Agent], window: int = _fence.SHIPPED_WINDOW_SEC) -> Iterator[_fence.Table]:
    """One coordinator, where a holder that says nothing for ``window`` seconds loses its grant."""
    with running_one(_at_own_address(store[0]), store[1], **_fence.limits(window)) as one:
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


def _killed(store: tuple[tuple[Host, Host], Store, Agent], leg: Leg, rounds: int = 1) -> list[_dead_holder.Killed]:
    hosts, fresh, owner = store
    with closing(Coordinators(_at_own_address(hosts), fresh, tls=True)) as two:
        stage = _dead_holder.Stage(two, owner, leg)
        return [stage.killed(number) for number in range(rounds)]


def test_a_killed_writers_grants_are_taken_back_by_the_other_coordinator(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    """Two rounds: the second one starts from what the first one left behind."""
    leg = Leg(LIMITS)

    rounds = _killed(store, leg, rounds=2)

    assert [_dead_holder.judge_both(played, leg) for played in rounds] == [AS_IT_MUST] * 2, rounds
    assert changed_functions(store[2], store[1].schema) == set()


@pytest.mark.parametrize("second", [APART_SEC, -APART_SEC], ids=["the-second-ahead", "the-second-behind"])
def test_no_live_grant_ends_early_and_no_dead_one_stays_with_the_clocks_apart(
    second: int, store: tuple[tuple[Host, Host], Store, Agent]
) -> None:
    leg = apart(LIMITS, second)

    (played,) = _killed(store, leg)

    assert _dead_holder.judge_live(played, leg) == AS_IT_MUST, played
    assert _dead_holder.judge_dead(played, leg) == AS_IT_MUST, played


def test_negative_control_keeps_a_dead_grant_when_nobody_looks_for_silent_holders(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    leg = Leg(LIMITS, sweeps=False)

    (played,) = _killed(store, leg)

    assert _dead_holder.judge_without_a_sweep(played, leg) == AS_IT_MUST, played
    assert _dead_holder.judge_dead(played, leg).word == REFUTED


def test_negative_control_ends_a_live_grant_early_and_keeps_a_dead_one_by_the_senders_clock(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    execute(store[2], signs_of_life_in_the_senders_time(store[1].schema))
    assert changed_functions(store[2], store[1].schema) == {"record_heartbeat"}
    leg = apart(LIMITS._replace(hold=60), APART_SEC)

    (played,) = _killed(store, leg)

    assert _dead_holder.judge_senders_time(played, leg) == AS_IT_MUST, played
    assert (_dead_holder.judge_dead(played, leg).word, _dead_holder.judge_live(played, leg).word) == (REFUTED, REFUTED)


def test_a_commit_whose_answer_is_lost_is_still_told_as_a_win(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    hosts, fresh, owner = store
    with closing(Coordinators(_at_own_address(hosts), fresh, tls=True)) as two:
        stage = _lost_answer.CutStage(two, owner)
        rounds = [stage.lost(number) for number in range(_lost_answer.ROUNDS)]

    assert [_lost_answer.judge_lost(played) for played in rounds] == [AS_IT_MUST] * len(rounds), rounds
    assert changed_functions(owner, fresh.schema) == set()


def test_negative_control_refuses_a_commit_that_landed_when_the_look_up_forgets_it(
    store: tuple[tuple[Host, Host], Store, Agent],
) -> None:
    hosts, fresh, owner = store
    execute(owner, look_up_that_forgets(fresh.schema))
    assert changed_functions(owner, fresh.schema) == {"cancel_commit"}
    with closing(Coordinators(_at_own_address(hosts), fresh, tls=True)) as two:
        played = _lost_answer.CutStage(two, owner).lost(0)

    assert _lost_answer.judge_forgetful(played) == AS_IT_MUST, played
    assert _lost_answer.judge_lost(played).word == REFUTED
