# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Late commits from another machine: of a writer that was stopped meanwhile, and
of one that holds an old coordinator epoch.

One coordinator and its Postgres store run on the first machine, every writer
on the second. The test requires two kinds of late commit to be refused, and
the store to hold what it held before:

- A writer holds two files and its process is stopped, not ended. The
  coordinator's sweep takes both grants back. Then the process goes on and
  commits, on the ordinary route and on the one that names the version.
- A writer has read a coordinator epoch, which an operator then advances with
  the shipped command. It commits with the old number on both routes, and so
  does ``CoherentVolume.write_cas_at``.

It then requires the same commits to land on a store whose check was removed:
a test that cannot fail shows nothing. The ordinary commit of the stopped
writer has no such control. It is refused because the grant is gone, and a
neighbour that was sent the same reads shows that a grant that is kept is good.

What this does not show:

- Nobody else takes or commits the stopped writer's files. If somebody had
  committed one of them, or still held it, the version check or that writer's
  grant would refuse the late commit first, and the generation check would not
  decide.
- The sweep acts on silence. A writer that only says nothing loses its grant
  the same way.
- The store counts no refusal for an ordinary commit whose grant is gone.
- The stopped writer speaks the documented routes. The shipped client does not
  end in ``stale_read_generation``: a ``write()`` stopped between its two calls
  raises ``CommitPreempted`` with the new bytes already in its own file, and
  ``write_cas_at`` commits under a new identity, so after a stop alone it lands.
  Nothing is lost by that, since nobody changed the file.
- A commit of several files at once is decided by a function of its own, which
  makes both checks itself. None is sent here.
- Only commits through the coordinator are checked. ``CoherentRow`` and
  ``CoherentObject`` commit without it.
- A writer whose process has ended is not run here.
- A silent holder loses its grant after about 10 s here, with at most a second
  between two sweeps, and after about 3 s in ``test_one_machine.py``. As shipped
  it is 600 s, so how long the sweep took here says nothing about that and is no
  bound.
- The link works, there is one coordinator, and the epoch moves only because
  the test plays an operator who advances it. No second coordinator takes
  over. The containers in ``examples/cross_host/docker`` run on one machine and
  are not used here.

CI never runs it: every test here skips without a second machine. An operator
runs it with ``tools/run_two_host.py commit-fence``, which also judges the run.
``_run.py`` says what the hosts need. A writer that is stopped goes on by itself
when the run ends or is killed, and after a minute at the latest, unless the
process that stopped it was itself killed on that host.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, NamedTuple

from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.conformance._pg_races import FENCE_LEG, decision_without, function_without_epoch_check
from tests.two_host import _fence, _report
from tests.two_host._hosts import Agent, Hidden, check_time_left
from tests.two_host._race import Verdict, judge_leg, play_leg, settle
from tests.two_host._run import LEG_SEC, Run, needs_two_machines
from tests.two_host._setup import changed_functions, execute, provision, running_one

pytestmark = needs_two_machines("commit-fence", "a-late-commit-from-another-machine-is-refused")

# Far more than the way to the other machine takes, so that a grant is seen
# held after the stop. The sweep looks at least once a second.
WINDOW_SEC = 10


class Leg(NamedTuple):
    """One leg, on a store and a coordinator of its own. ``name`` is its name in the report."""

    name: str
    play: Callable[[_fence.Table, int], Any]
    judge: Callable[[Any], Verdict]
    window: int = _fence.SHIPPED_WINDOW_SEC
    # A control has a label, and what replaces the store's own functions before
    # the coordinator starts, by name.
    label: str = ""
    instead: dict[str, Callable[[str], str]] = {}


def play(run: Run, server: tuple[Agent, Hidden], leg: Leg) -> None:
    owner, store = server[0], provision(*server)
    for statement in leg.instead.values():
        execute(owner, statement(store.schema))
    assert changed_functions(owner, store.schema) == set(leg.instead)
    check_time_left(run.hosts, LEG_SEC)
    with running_one(run.hosts, store, **_fence.limits(leg.window)) as one:
        table = _fence.Table(one, owner, leg.window)
        pin = table.coordinator.hello["pin"].reveal()
        run.private += [table.coordinator.hello["secret"], store.password, Hidden(pin["tenant"]), Hidden(pin["store"])]
        rounds = play_leg(lambda number: leg.play(table, number), leg.judge, _fence.ROUNDS)
    played = _report.as_rounds(rounds)
    changed = {"label": leg.label, "changed": sorted(leg.instead), "rounds": played}
    run.report[leg.name] = changed if leg.label else played
    # Before the store is asked once more: a host that is gone by then must not hide a refuted round.
    settle(judge_leg(rounds, leg.judge, _fence.ROUNDS))
    assert changed_functions(owner, store.schema) == set(leg.instead)


def test_two_machines_run_the_commits_code(run: Run) -> None:
    """The fixture refuses anything else. This writes down which two they were."""
    run.write_down_the_hosts()


def test_a_stopped_writers_late_commits_are_refused(run: Run, server: tuple[Agent, Hidden]) -> None:
    run.report["window_sec"] = WINDOW_SEC
    play(run, server, Leg("stopped_writer", _fence.Table.stopped, _fence.judge_stopped, WINDOW_SEC))


def test_an_old_epochs_late_commits_are_refused(run: Run, server: tuple[Agent, Hidden]) -> None:
    play(run, server, Leg("old_epoch", _fence.Table.advanced, _fence.judge_advanced))


def test_negative_control_lets_a_stopped_writer_in_without_the_generation_check(
    run: Run, server: tuple[Agent, Hidden]
) -> None:
    leg = Leg(
        "generation_check_removed",
        _fence.Table.stopped,
        _fence.judge_stopped_control,
        WINDOW_SEC,
        _report.STOPPED_CONTROL,
        {DECIDE_FUNCTION: lambda schema: decision_without(FENCE_LEG, schema)},
    )
    play(run, server, leg)


def test_negative_control_lets_an_old_epoch_in_without_the_epoch_check(
    run: Run, server: tuple[Agent, Hidden]
) -> None:
    leg = Leg(
        "epoch_check_removed",
        _fence.Table.advanced,
        _fence.judge_advanced_control,
        label=_report.ADVANCED_CONTROL,
        instead={
            name: lambda schema, name=name: function_without_epoch_check(name, schema)
            for name in _fence.EPOCH_CHECKED_IN
        },
    )
    play(run, server, leg)


def test_the_report_is_written(run: Run) -> None:
    run.write_the_report("commit-fence")
