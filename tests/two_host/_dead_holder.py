# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""One round of the dead holder test, and the verdict on it. Not a test module.

Two coordinators serve one tenant, which is NOT a supported setup. The first
runs beside the store, the second on the other host with both writers. One
writer takes its grants through the second coordinator, and then both are ended
with SIGKILL. The other writer goes on through the first one. A leg says where the
clocks are meanwhile: that of each coordinator's process, and the second host's own.

When a grant ended is seen from outside: the store's owner looks at it again and
again, and reads the clock of the store's host with each look. The stamps that
the store puts on a sign of life and on a grant's end do not decide it, since a
wrong stamp is one of the faults to be seen. A dead writer's grant is counted
from the kill. Its last sign of life came sooner than that, so the time since
that sign comes off the earliest end that is right, and so does the second that
the store may lose by counting in whole ones.

The order of the judges matters. First every sign that the round went as it had
to: without one the word is ``CANNOT_TELL``. Then the grant itself: one that
stands for too long or ends too soon is ``REFUTED``, whoever ended it. Then the
late commits. Only what would pass is then asked who ended the grants, and why,
and whether the store's stamps agree.
"""

from __future__ import annotations

import contextlib
import json
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, NamedTuple

from tests.two_host._fence import (
    LANDED,
    NO_LONGER_HELD,
    OLD_GENERATION,
    Outcome,
    Reading,
    Sent,
    commit_again,
    first_missing,
    granted,
    judge_commits,
    outcome,
    read_backend_counters,
    worst,
)
from tests.two_host._hosts import Agent, CannotTell, HostFailed
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, SEED, Verdict, content_hash
from tests.two_host._setup import Coordinators, execute

# How many rounds each leg of a two-host run plays. Every step is seen before the next one.
ROUNDS = 3
_CLOCKS_APART_MS = 2_000
_SWEEPS_BEFORE_THE_KILL = 3
_NEVER_SEC = 3_600
_SEEN_WITHIN_SEC = 5.0
_LATE = "late"
DEAD = ("ordinary", "checked")


class Limits(NamedTuple):
    """The coordinators' settings, in seconds. ``spare`` is what a sweep itself
    may take, and what the store loses by counting in whole seconds."""

    silence: int
    sweep: float
    hold: int
    spare: int = 1

    def config(self, *, sweeps: bool = True) -> dict[str, float]:
        every = self.sweep if sweeps else _NEVER_SEC
        return {
            "grant_heartbeat_timeout_sec": self.silence,
            "sweep_interval_sec": every,
            "grant_max_hold_sec": self.hold,
        }

    def ends_by(self, limit: int) -> float:
        """The bound: a grant that is due after ``limit`` is gone by then."""
        return limit + self.sweep + self.spare

    def in_ms(self) -> dict[str, int]:
        """The settings and both bounds, as a report says them."""
        said = {"silence": self.silence, "sweep": self.sweep, "hold": self.hold}
        said |= {"silent_ends_by": self.ends_by(self.silence), "any_ends_by": self.ends_by(self.hold)}
        return {name: round(seconds * 1000) for name, seconds in said.items()}


class Clocks(NamedTuple):
    """How many seconds a leg puts each clock ahead of the store's: the one each
    coordinator reads, and the second host's own."""

    first: int = 0
    second: int = 0
    host: int = 0


class Leg(NamedTuple):
    """The settings of a leg. ``sweeps`` is whether the first coordinator looks for silent holders."""

    limits: Limits
    clocks: Clocks = Clocks()
    sweeps: bool = True


def apart(limits: Limits, second: int, host: int = 0) -> Leg:
    """The clocks of the two coordinators to both sides of the store's. ``host`` is
    how much of the second one's comes from its host."""
    return Leg(limits, Clocks(first=-second, second=second, host=host))


# How far each clock is put from the store's, in seconds: far beyond every limit here.
APART_SEC = 120
# What two machines play, by the name of the leg in the report.
LIMITS = Limits(silence=6, sweep=0.6, hold=18)
LEGS = {
    "clocks_alike": Leg(LIMITS),
    "second_clock_ahead": apart(LIMITS, APART_SEC, APART_SEC),
    "second_clock_behind": apart(LIMITS, -APART_SEC, -APART_SEC),
    "nobody_looks": Leg(LIMITS, sweeps=False),
    # Nothing but silence may end a grant while anybody looks.
    "senders_time": apart(LIMITS._replace(hold=60), APART_SEC, APART_SEC),
}


# --- what a round showed ----------------------------------------------------------------


@dataclass(frozen=True)
class Tenure:
    """How long one write grant stood. Milliseconds are counted from the kill for
    the dead writer's, and from when it was given for the other one.

    ``given``       whether the writer was told that it has it
    ``unsure_ms``   how much earlier than that moment the count may have to begin
    ``stood_ms``    the last look at the store that showed it
    ``gone_ms``     the first look that did not, or nothing while it stands
    ``stamped_ms``  where the store itself says that it ended
    ``trigger``     why, by the store
    ``generation``  the file's generation after it
    """

    given: bool
    unsure_ms: int
    stood_ms: int | None
    gone_ms: int | None
    stamped_ms: int | None
    trigger: str | None
    generation: int


@dataclass(frozen=True)
class Life:
    """A writer's signs of life: how many it sent, how many were answered, the
    longest time without one, and how far from the moment of the kill the store
    has the last one."""

    sent: int
    answered: int
    gap_ms: int
    stamped_ms: int


@dataclass(frozen=True)
class Killed:
    """What the round of a killed writer and its coordinator showed.

    ``clocks``       how far each clock was ahead of the store's, first and last
    ``drift_ms``     how far the store's clock and the runner's came apart
    ``epoch_moved``  whether the coordinator epoch did not stay the same
    ``held_ms``      how long the dead writer can have had its first grant at its last sign of life
    ``sweeps``       how many each coordinator finished between the grants and the kill,
                     the first one ``after`` it, until the dead writer's grants were
                     gone or overdue, and the second one after it was ``back``
    ``states``       the two processes right before the kill, and after it
    ``connected``    the second coordinator's connections to the store, before and after
    ``life``         of the dead writer and of the live one
    ``grants``       the dead writer's two, and the live one's
    ``taken``        the grants that the first coordinator says it took back, by trigger
    ``commits``      the two of a process that came back in the dead writer's place,
                     and one more of it ``again``, after a new read and a new grant
    """

    clocks: dict[str, list[int]]
    drift_ms: int
    epoch_moved: bool
    held_ms: int
    sweeps: dict[str, int]
    states: dict[str, list[str]]
    connected: list[int]
    life: dict[str, Life]
    grants: dict[str, Tenure]
    taken: dict[str, int]
    commits: dict[str, Outcome]


def read_back(raw: dict[str, Any]) -> Killed:
    """A round from a report."""
    kinds = {"life": Life, "grants": Tenure, "commits": Outcome}
    built = {key: {name: kind(**one) for name, one in raw[key].items()} for key, kind in kinds.items()}
    return Killed(**{**raw, **built})


# --- verdicts ---------------------------------------------------------------------------


class _Due(NamedTuple):
    """When a grant has to end, and by what."""

    whose: str
    names: tuple[str, ...]
    limit: int
    trigger: str


def _due(limits: Limits) -> tuple[_Due, _Due]:
    dead = _Due("the dead writer's grant", DEAD, limits.silence, "reclaim_heartbeat")
    return dead, _Due("the live writer's grant", ("live",), limits.hold, "reclaim_max_hold")


def _too_long(due: _Due) -> str:
    return f"{due.whose} stood longer than the bound"


def _too_soon(due: _Due) -> str:
    return f"{due.whose} ended before its time"


def _unseen(played: Killed, leg: Leg) -> str:
    """Which sign that the round went as it had to is missing, or nothing."""
    quiet = max(one.gap_ms for one in played.life.values())
    wrong = max(abs(ms - at * 1000) for name, at in leg.clocks._asdict().items() for ms in played.clocks[name])
    ended = all(before not in ("", "Z") and after in ("", "Z") for before, after in played.states.values())
    last_kill_ms = (leg.limits.hold - leg.limits.silence) * 1000
    return first_missing((
        (all(one.given for one in played.grants.values()), "a writer was not given its write grant"),
        (wrong <= _CLOCKS_APART_MS, "a clock was not where this leg puts it"),
        (played.drift_ms <= _CLOCKS_APART_MS, "the store's clock and the runner's came apart"),
        (not played.epoch_moved, "the coordinator epoch moved"),
        (played.held_ms <= last_kill_ms, "the longest hold may have ended the dead writer's grants first"),
        (all(one.sent == one.answered > 0 for one in played.life.values()), "a sign of life was not answered"),
        (quiet < (leg.limits.silence - 1) * 1000, "a writer was silent for too long"),
        (played.sweeps["second"] >= _SWEEPS_BEFORE_THE_KILL, "the second coordinator did not look for silent holders"),
        (ended, "the writer and its coordinator were not both seen to end by the kill"),
        (played.connected[0] > 0 == played.connected[1], "the killed coordinator stayed connected to the store"),
    ))


def _tenure(seen: Tenure, due: _Due, limits: Limits) -> Verdict:
    """Whether one grant ended when it had to."""
    if (seen.stood_ms or 0) > limits.ends_by(due.limit) * 1000:
        return Verdict(REFUTED, _too_long(due))
    if seen.gone_ms is None:
        return Verdict(CANNOT_TELL, f"nobody saw {due.whose} end")
    if seen.gone_ms < _earliest(seen, due):
        return Verdict(REFUTED, _too_soon(due))
    return Verdict(PASSED, "")


def _earliest(seen: Tenure, due: _Due) -> int:
    """The store counts in whole seconds, so a limit may be over up to a second sooner than it says."""
    return (due.limit - 1) * 1000 - seen.unsure_ms


def _stamped_right(seen: Tenure, due: _Due, limits: Limits) -> bool:
    """Whether the store's stamp, in whole seconds, puts the end where it was
    seen, and not after the bound, where nobody may have looked."""
    at, stood = seen.stamped_ms, seen.stood_ms
    if at is None or stood is None:
        return False
    return max(stood, _earliest(seen, due)) - 1000 <= at <= min(seen.gone_ms, limits.ends_by(due.limit) * 1000)


def _silent_for_long_enough(seen: list[Tenure], due: _Due, last_sign_ms: int) -> bool:
    """Whether the store's own stamps, both in whole seconds, are as far apart as
    a sweep needs them. The kill takes a while, and what comes off for that may
    leave no earliest end to speak of."""
    ended = [one.stamped_ms for one in seen]
    return None not in ended and all(round((at - last_sign_ms) / 1000) >= due.limit for at in ended)


def _qualified(played: Killed, due: _Due, limits: Limits) -> Verdict:
    """Whether a grant that ended in time was also ended by what had to end it."""
    seen, silent = [played.grants[name] for name in due.names], due.names == DEAD
    life = played.life["dead" if silent else "live"]
    stamped = all(_stamped_right(one, due, limits) for one in seen)
    missing = first_missing((
        (played.sweeps["first"] >= _SWEEPS_BEFORE_THE_KILL, "the first coordinator did not look while both lived"),
        (played.sweeps["back"] == 0, "the second coordinator looked for silent holders after it was back"),
        (all(one.trigger == due.trigger for one in seen), f"{due.whose} ended for another reason"),
        (all(one.generation == 1 for one in seen), f"{due.whose} did not end in one new generation"),
        (played.taken.get(due.trigger) == len(seen), f"the first coordinator does not say that it ended {due.whose}"),
        (stamped, f"the store's stamp says something else of {due.whose}"),
        (-life.gap_ms - 2_000 <= life.stamped_ms <= 0, "the last sign of life is not stamped with the time it came"),
        (
            not silent or _silent_for_long_enough(seen, due, life.stamped_ms),
            f"the store counted too few seconds of silence before it ended {due.whose}",
        ),
    ))
    return Verdict(CANNOT_TELL, missing) if missing else Verdict(PASSED, "")


def _returned(played: Killed) -> Verdict:
    """Both late commits are refused, and the one after a new grant lands."""
    judged = judge_commits(played.commits, {"ordinary": NO_LONGER_HELD, "checked": OLD_GENERATION})
    if judged.word == PASSED and played.commits["again"] != LANDED:
        return Verdict(CANNOT_TELL, "the commit under a new grant did not land")
    return judged


def _judge(played: Killed, leg: Leg, due: _Due) -> Verdict:
    if missing := _unseen(played, leg):
        return Verdict(CANNOT_TELL, missing)
    steps = [worst(_tenure(played.grants[name], due, leg.limits) for name in due.names)]
    if due.names == DEAD:
        steps.append(_returned(played))
    return worst([*steps, _qualified(played, due, leg.limits)])


def judge_dead(played: Killed, leg: Leg) -> Verdict:
    """The first coordinator took the dead writer's grants back in time, and
    the process that came back could not commit under them."""
    return _judge(played, leg, _due(leg.limits)[0])


def judge_live(played: Killed, leg: Leg) -> Verdict:
    """The live writer kept its grant for as long as anybody may hold one."""
    return _judge(played, leg, _due(leg.limits)[1])


def judge_both(played: Killed, leg: Leg) -> Verdict:
    return worst((judge_dead(played, leg), judge_live(played, leg)))


def saw_the_fault(found: Verdict, why: str) -> Verdict:
    """What a control has to show: that the judge refutes its round, and for this reason."""
    if found == Verdict(REFUTED, why):
        return Verdict(PASSED, "")
    word = CANNOT_TELL if found.word == CANNOT_TELL else REFUTED
    return Verdict(word, f"the judge did not see the fault of the control: {found.why or 'it let the round pass'}")


def judge_without_a_sweep(played: Killed, leg: Leg) -> Verdict:
    """The first coordinator never looks. Nobody takes the dead writer's grants
    back, and the process that came back commits under one of them."""
    if played.sweeps["first"] or played.sweeps["after"]:
        return Verdict(CANNOT_TELL, "the first coordinator looked for silent holders")
    if played.commits["ordinary"] != LANDED or any(played.taken.values()):
        return Verdict(CANNOT_TELL, "the dead writer's grants were not good to the end")
    return saw_the_fault(judge_dead(played, leg), _too_long(_due(leg.limits)[0]))


def judge_senders_time(played: Killed, leg: Leg) -> Verdict:
    """Signs of life carry the time of the coordinator that they came through.
    One whose clock is ahead keeps a dead writer's grants, and one whose clock is
    behind loses a live writer's at the next sweep."""
    if not played.sweeps["after"]:
        return Verdict(CANNOT_TELL, "the first coordinator did not look for silent holders after the kill")
    dead, live = _due(leg.limits)
    for name, at in (("dead", leg.clocks.second), ("live", leg.clocks.first)):
        if abs(played.life[name].stamped_ms - at * 1000) > played.life[name].gap_ms + _CLOCKS_APART_MS:
            return Verdict(CANNOT_TELL, "a sign of life does not carry its sender's time")
    kept = saw_the_fault(judge_dead(played, leg), _too_long(dead))
    return worst((kept, saw_the_fault(judge_live(played, leg), _too_soon(live))))


# --- what the store shows ---------------------------------------------------------------


class Look(NamedTuple):
    """One file's write grant in the store, at the time ``clock`` of its host.
    ``ended`` and ``sign`` are the store's stamps of the last grant that was
    taken back, and of its holder's last sign of life."""

    state: str | None
    trigger: str | None
    ended: int | None
    sign: int | None
    generation: int
    clock: float

    @property
    def held(self) -> bool:
        return self.state in ("EXCLUSIVE", "MODIFIED")


_LOOK = """
SELECT a.name, json_build_array(s.state, s.last_reclaim_trigger, s.last_reclaim_tick, h.last_tick, a.owner_generation,
  extract(epoch FROM clock_timestamp()))::text
FROM {schema}.artifacts a
LEFT JOIN {schema}.agent_states s
  ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.read_generation IS NOT NULL
LEFT JOIN {schema}.heartbeats h ON h.tenant_id = s.tenant_id AND h.agent = s.agent
WHERE a.name = ANY(%s)"""
# The view shows every database of the server, and another one may have a run of its own.
_CONNECTED = """
SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = %s"""


class Moment(NamedTuple):
    """When something happened, as the store's host had it, and how much sooner it may have been."""

    clock: float
    unsure: float = 0.0

    def ms_to(self, clock: float) -> int:
        return round((clock - self.clock) * 1000)


def silent_from(before: Look, after: Look, life: dict[str, Any]) -> Moment:
    """The look after a kill, and how much sooner the last sign of life can have
    come. A longer silence before that sign has nothing to do with it."""
    return Moment(after.clock, after.clock - before.clock + life["since"])


def tenure(looks: list[Look], since: Moment, *, given: bool) -> Tenure:
    """What a row of looks at one grant says, counted from a moment. Nothing after its end belongs to it."""
    end = next((number for number, one in enumerate(looks) if not one.held), len(looks))
    stood, gone = looks[:end], (looks[end:] or [None])[0]
    return Tenure(
        given=given,
        unsure_ms=round(since.unsure * 1000),
        stood_ms=since.ms_to(stood[-1].clock) if stood else None,
        gone_ms=since.ms_to(gone.clock) if gone else None,
        stamped_ms=since.ms_to(gone.ended) if gone and gone.ended is not None else None,
        trigger=gone.trigger if gone else None,
        generation=(gone or stood[-1]).generation,
    )


# --- the two coordinators ---------------------------------------------------------------


def _swept(coordinator: Agent) -> int:
    """How many sweeps it has finished since it started."""
    return coordinator.ask("clock")["sweeps"]


def _until(is_so: Callable[[], bool], within: float = _SEEN_WITHIN_SEC) -> bool:
    """Ask again and again. A caller that can go on without does, and what is
    missing is then missing from the round."""
    end = time.monotonic() + within
    while not (so := is_so()) and time.monotonic() < end:
        time.sleep(0.05)
    return so


class Stage:
    """Two coordinators on one tenant, and what stands beside them."""

    def __init__(self, two: Coordinators, owner: Agent, leg: Leg) -> None:
        self.two, self.owner, self.leg = two, owner, leg
        self.at, self.on = two.hosts
        two.start(self.at, config=leg.limits.config(sweeps=leg.sweeps), ahead=leg.clocks.first)
        self.beside = two.agent(self.on, "host")
        self._began = self.clock(), time.monotonic()

    @property
    def first(self) -> Agent:
        return self.two.coordinators[self.at.label]

    @property
    def second(self) -> Agent:
        return self.two.coordinators[self.on.label]

    def start_second(self, *, sweeps: bool = True) -> None:
        """The second coordinator, always in the same folder, once the one before it is gone."""
        if self.on.label in self.two.coordinators:
            self.second.close()
            if not _until(lambda: self.connected() == 0):
                raise HostFailed(f"{self.second.name}: still connected to the store after its end")
        # The host's own clock moves this process too.
        ahead = self.leg.clocks.second - self.leg.clocks.host
        self.two.start(self.on, first=self.two.pin, config=self.leg.limits.config(sweeps=sweeps), ahead=ahead)

    def connected(self) -> int:
        """How many connections the second coordinator has to the store."""
        return int(execute(self.owner, _CONNECTED, self.on.label)[0][0])

    def clock(self) -> float:
        """The time of the store's host."""
        return float(execute(self.owner, "SELECT extract(epoch FROM clock_timestamp())")[0][0])

    def drift_ms(self) -> int:
        """How far the store's clock and the runner's came apart since this leg began."""
        stored, waited = self.clock() - self._began[0], time.monotonic() - self._began[1]
        return round(abs(stored - waited) * 1000)

    def ahead_ms(self, agent: Agent) -> int:
        """How far the clock that an agent reads is ahead of the store's."""
        before = self.clock()
        said = agent.ask("clock")["clock"]
        return round((said - (before + self.clock()) / 2) * 1000)

    def look(self, paths: dict[str, str]) -> dict[str, Look]:
        rows = execute(self.owner, _LOOK.format(schema=self.two.store.schema), list(paths.values()))
        found = {path: Look(*json.loads(text)) for path, text in rows}
        if len(rows) != len(paths) or found.keys() != set(paths.values()):
            raise HostFailed(f"the store has {len(rows)} grants on {len(paths)} files")
        return {name: found[path] for name, path in paths.items()}

    def read(self, paths: dict[str, str]) -> dict[str, Reading]:
        return read_backend_counters(self.owner, self.two.store.schema, paths)

    def killed(self, number: int) -> Killed:
        return _Round(self, number).play()


# --- playing a round --------------------------------------------------------------------


class _Kill(NamedTuple):
    """The moment that the dead writer's silence is counted from, and what was seen of the kill."""

    moment: Moment
    states: dict[str, list[str]]
    connected: list[int]
    life: dict[str, Any]
    looks: dict[str, Look]


class _Round:
    def __init__(self, stage: Stage, number: int) -> None:
        self._stage, self._limits = stage, stage.leg.limits
        self._paths = {name: f"docs/plans/killed-{number}-{name}.md" for name in (*DEAD, "live")}
        self._looks: dict[str, list[Look]] = {name: [] for name in self._paths}
        self._given: dict[str, bool] = {}
        self._began, self._is_back = 0.0, False
        stage.start_second()
        self._dying = stage.two.client(stage.on, "drive", stage.on)
        self._living = stage.two.client(stage.on, "drive", stage.at)

    def play(self) -> Killed:
        clocks, taken = self._clocks("first", "second", "host"), self._taken()
        given = self._take()
        epoch, sweeps = self._epoch(), self._stand()
        later, memory = self._clocks("second"), self._dying.ask("memory")
        kill, at_the_kill = self._kill(), _swept(self._stage.first)
        self._watch(DEAD, kill.moment, self._limits.silence)
        sweeps["after"] = _swept(self._stage.first) - at_the_kill
        commits = self._come_back(memory)
        self._watch(("live",), given, self._limits.hold)
        later |= self._clocks("first", "host")
        sweeps["back"] = _swept(self._stage.second) if self._is_back else 0
        lives = {"dead": (kill.life, kill.looks["checked"]), "live": (self._living.ask("lived"), kill.looks["live"])}
        since = {**dict.fromkeys(DEAD, kill.moment), "live": given}
        played = Killed(
            clocks={name: [at, later[name]] for name, at in clocks.items()},
            drift_ms=self._stage.drift_ms(),
            epoch_moved=self._epoch() != epoch,
            held_ms=round((kill.moment.clock - kill.moment.unsure - self._began) * 1000),
            sweeps=sweeps,
            states=kill.states,
            connected=kill.connected,
            life={name: _life(*seen) for name, seen in lives.items()},
            grants={name: tenure(self._looks[name], since[name], given=self._given[name]) for name in self._paths},
            taken=self._taken_since(taken),
            commits=commits,
        )
        self._living.close()
        return played

    def _look(self) -> dict[str, Look]:
        now = self._stage.look(self._paths)
        for name, one in now.items():
            self._looks[name].append(one)
        return now

    def _epoch(self) -> int:
        return self._stage.read(self._paths)["live"].epoch

    def _clocks(self, *names: str) -> dict[str, int]:
        stage = self._stage
        agents = {"first": lambda: stage.first, "second": lambda: stage.second, "host": lambda: stage.beside}
        return {name: stage.ahead_ms(agents[name]()) for name in names}

    def _take(self) -> Moment:
        """Both writers take their grants and begin to show life. When the live one's was given."""
        body, self._began = content_hash(SEED), self._stage.clock()
        for name, path in self._paths.items():
            writer = self._living if name == "live" else self._dying
            writer.ask("read", path=path, hash=body)
            before = self._stage.clock()
            self._given[name] = granted(writer.ask("edit", path=path)["answer"])
            now = self._stage.clock()
        for writer, name in ((self._dying, "checked"), (self._living, "live")):
            writer.ask("live", path=self._paths[name], hash=body, every=self._limits.silence / 10)
        self._look()
        return Moment(now, now - before)

    def _stand(self) -> dict[str, int]:
        """Look at the grants until both coordinators have looked for silent
        holders often enough, and say how often that was."""
        agents = {"first": self._stage.first, "second": self._stage.second}
        start = {name: _swept(agent) for name, agent in agents.items()}
        now = dict(start)

        def often_enough() -> bool:
            self._look()
            now.update({name: _swept(agent) for name, agent in agents.items()})
            sweeping = agents if self._stage.leg.sweeps else ("second",)
            return all(now[name] - start[name] >= _SWEEPS_BEFORE_THE_KILL for name in sweeping)

        _until(often_enough)
        return {name: now[name] - start[name] for name in agents}

    def _kill(self) -> _Kill:
        stage, before = self._stage, self._look()
        life, connected = self._dying.ask("lived"), stage.connected()
        whom = {"writer": self._dying, "coordinator": stage.second}
        processes = [{name: agent.hello[name] for name in ("pid", "started")} for agent in whom.values()]
        said = stage.beside.ask("kill", processes=processes)
        after = self._look()
        _until(lambda: stage.connected() == 0)
        return _Kill(
            moment=silent_from(before["live"], after["live"], life),
            states={name: [said["before"][at], said["after"][at]] for at, name in enumerate(whom)},
            connected=[connected, stage.connected()],
            life=life,
            looks=after,
        )

    def _watch(self, names: Iterable[str], since: Moment, limit: int) -> None:
        """Look until the named grants are gone, or have stood longer than they may."""
        bound = self._limits.ends_by(limit)
        end = time.monotonic() + bound + _SEEN_WITHIN_SEC
        while time.monotonic() < end:
            now = self._look()
            if not any(now[name].held for name in names) or now["live"].clock > since.clock + bound + 0.5:
                return
            time.sleep(self._limits.sweep / 3)

    def _come_back(self, memory: dict[str, Any]) -> dict[str, Outcome]:
        """A new process has the dead writer's session, versions and epoch
        numbers, and commits through a new coordinator in the old one's place.
        That one never looks for silent holders, so what it finds is the first
        one's work. A host that fails here does not hide what became of the grants."""
        stage, commits = self._stage, dict.fromkeys((*DEAD, "again"), Outcome("none"))
        with contextlib.suppress(CannotTell):
            stage.start_second(sweeps=False)
            self._is_back = True
            back = stage.two.client(stage.on, "drive", stage.on, **memory)
            commits |= self._late(back)
            commits["again"] = commit_again(back, self._paths["ordinary"], lambda: stage.read(self._paths)["ordinary"])
            # Otherwise the first coordinator would take that grant back too, and
            # its count would turn a round that passes into one that cannot tell.
            back.ask("leave")
        return commits

    def _late(self, back: Agent) -> dict[str, Outcome]:
        body, start = content_hash(_LATE), self._stage.read(self._paths)
        said = {
            "ordinary": back.ask("finish", path=self._paths["ordinary"], hash=body),
            "checked": back.ask("commit", path=self._paths["checked"], expected=1, hash=body),
        }
        end = self._stage.read(self._paths)
        return {
            name: outcome(Sent(_LATE, start[name].epoch, checked=name == "checked"), one, (start[name], end[name]))
            for name, one in said.items()
        }

    def _taken(self) -> dict[str, int]:
        return self._living.ask("status")["reclaims"]

    def _taken_since(self, before: dict[str, int]) -> dict[str, int]:
        """The count follows the store by as much as a sweep takes."""
        ended = sum(any(one.trigger for one in looks) for looks in self._looks.values())
        _until(lambda: sum(self._taken().values()) - sum(before.values()) >= ended, within=2)
        return {trigger: count - before.get(trigger, 0) for trigger, count in self._taken().items()}


def _life(said: dict[str, Any], seen: Look) -> Life:
    stamped = Moment(seen.clock).ms_to(seen.sign or 0)
    return Life(said["sent"], said["answered"], round(said["gap"] * 1000), stamped)
