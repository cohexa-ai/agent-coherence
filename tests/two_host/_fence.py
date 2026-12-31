# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""One round of the commit fence test, and the verdict on it. Not a test module.

One coordinator and its Postgres store run on the first host, every writer on
the second. There are two kinds of round:

:class:`Stopped`   a writer holds two files and is stopped, not ended. The
                   sweep takes its grants back. Then it goes on, with the two
                   commits it was sent while it was stopped
:class:`Advanced`  a writer has read a coordinator epoch that an operator then
                   advances, and commits with the number it read

A round holds how far a number moved, never the number itself, so it can go
into a report, and the same judges run on one just played and on one read back.

A late commit is ``REFUTED`` only when every sign shows that the round went as
it had to. Without one the word is ``CANNOT_TELL``, even when the commit landed:
it may not have been late. What landed is what the store holds, whatever the
writer was told. An advance that the command reported and the store does not
show is ``REFUTED`` by itself.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from typing import Any, NamedTuple, TypeVar

from ccs.adapters.claude_code.lifecycle import LifecycleConfig
from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.two_host._hosts import Agent, HostFailed
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, SEED, Verdict, content_hash
from tests.two_host._setup import Coordinators, execute

# How many rounds each leg of a two-host run plays. Nothing here is a matter of
# chance: every step is seen before the next one, so many rounds would add little.
ROUNDS = 3
# The two of the store's commits that a late writer can reach here.
EPOCH_CHECKED_IN = (DECIDE_FUNCTION, "commit_held")
# One name for what a late commit sends and what the store is then searched for.
_LATE_BODY = "late"
_RECLAIMED_WITHIN_SEC = 30.0
_CLOCKS_APART_MS = 2_000
SHIPPED_WINDOW_SEC = LifecycleConfig().grant_heartbeat_timeout_sec
_REASON = re.compile(r"([a-z][a-z_]*)(?:[: ].*)?", re.DOTALL)
_UNCONFIRMED = {"commit_unconfirmed", "internal"}


def limits(window: int) -> dict[str, float]:
    """The coordinator's settings under which a holder that says nothing for
    ``window`` seconds loses its grant, or up to a second sooner, since the store
    counts in whole seconds. As shipped it waits far longer, and looks less often."""
    return {} if window == SHIPPED_WINDOW_SEC else {"grant_heartbeat_timeout_sec": window, "sweep_interval_sec": window / 10}


# --- what the store holds ---------------------------------------------------------------


class Reading(NamedTuple):
    """One file in the store. ``claims`` has the state, the claimed generation
    and the reclaim's trigger of every session that ever took the write grant."""

    version: int
    content: str
    generation: int
    claims: list[list[Any]]
    refusals: dict[str, int]
    epoch: int
    advances: list[list[Any]]
    clock: float


_READ = """
SELECT a.name, json_build_array(a.version, a.content_hash, a.owner_generation,
  (SELECT coalesce(json_agg(json_build_array(s.state, s.read_generation, s.last_reclaim_trigger)), '[]')
     FROM {schema}.agent_states s
     WHERE s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.read_generation IS NOT NULL),
  (SELECT coalesce(json_object_agg(r.reason, r.counted), '{{}}') FROM (
     SELECT c.reason, sum(c.count) AS counted FROM {schema}.conflict_counters c
     WHERE c.tenant_id = a.tenant_id AND c.artifact_id = a.artifact_id GROUP BY c.reason) r),
  (SELECT e.epoch FROM {schema}.coordinator_epochs e WHERE e.tenant_id = a.tenant_id),
  (SELECT coalesce(json_agg(json_build_array(v.epoch, v.reason) ORDER BY v.epoch), '[]')
     FROM {schema}.epoch_advances v WHERE v.tenant_id = a.tenant_id),
  extract(epoch FROM clock_timestamp()))::text
FROM {schema}.artifacts a WHERE a.name = ANY(%s)"""


def read_backend_counters(owner: Agent, schema: str, paths: dict[str, str]) -> dict[str, Reading]:
    """Every named path as the store holds it, read by its owner in one statement."""
    rows = execute(owner, _READ.format(schema=schema), list(paths.values()))
    found = {path: Reading(*json.loads(text)) for path, text in rows}
    if len(rows) != len(paths) or found.keys() != set(paths.values()):
        raise HostFailed(f"the store has {len(rows)} files for {len(paths)} paths")
    return {name: found[path] for name, path in paths.items()}


@dataclass(frozen=True)
class Grant:
    """How a write grant stands, and how far the file's numbers moved since it was given."""

    state: str = "EXCLUSIVE"
    trigger: str | None = None
    claim: int = 0
    generation: int = 0
    version: int = 0


HELD, RECLAIMED = Grant(), Grant("INVALID", "reclaim_heartbeat", generation=1)


def grant(first: Reading, now: Reading) -> Grant:
    if len(first.claims) != 1 or len(now.claims) != 1:
        return Grant("unknown")
    (_, before, _), (state, claim, trigger) = first.claims[0], now.claims[0]
    moved = claim - before, now.generation - first.generation, now.version - first.version
    return Grant(state, trigger, *moved)


# --- what became of a commit ------------------------------------------------------------


class Sent(NamedTuple):
    """A commit that a writer sent. ``epoch`` is the one it had read by then,
    and ``checked`` whether its route names the version, so that a success
    without one is not a plain success."""

    body: str
    epoch: int
    checked: bool = True


@dataclass(frozen=True)
class Outcome:
    """What a writer was told of its commit, and what the store shows of it.

    ``told``        ``landed`` for a plain success, ``noted`` for one that says it
                    is less, ``none`` for no usable answer, or the refusal's reason
    ``named``       whether the epoch number it sent is the one it had read
    ``numbers``     the numbers in the answer, and whether each is the store's
    ``reclaimed``   whether the answer says that the grant was reclaimed
    ``version``     how far the file's version moved, and ``generation`` its generation
    ``content``     whose content the store holds: ``before``, ``its own``, ``other``
    ``counted``     the refusals the store counted for the file
    ``claims_kept`` whether a commit that did not land left every session's hold
                    on the file as it was
    """

    told: str
    named: str = "as read"
    numbers: dict[str, bool] = field(default_factory=dict)
    reclaimed: bool = False
    version: int = 0
    generation: int = 0
    content: str = "before"
    counted: dict[str, int] = field(default_factory=dict)
    claims_kept: bool = True


_PAIR = {"captured_generation": True, "owner_generation": True}
_VERSION, _EPOCHS = {"current_version": True}, {"named": True, "store": True}
LANDED = Outcome("landed", version=1, content="its own")
LANDED_CHECKED = Outcome("landed", numbers={"version": True}, version=1, content="its own")
NO_LONGER_HELD = Outcome("commit_not_allowed", numbers=_PAIR, reclaimed=True)
OLD_GENERATION = Outcome(
    "stale_read_generation", numbers={**_VERSION, **_PAIR}, counted={"stale_read_generation": 1}
)
OLD_EPOCH = Outcome("epoch_stale", numbers=_EPOCHS, counted={"epoch_stale": 1})
OLD_EPOCH_CHECKED = Outcome("epoch_stale", numbers={**_VERSION, **_EPOCHS}, counted={"epoch_stale": 1})
# The shipped client's error names no epoch.
OLD_EPOCH_CLIENT = Outcome("epoch_stale", numbers=_VERSION, counted={"epoch_stale": 1})


def _told(answer: dict[str, Any], plain: set[str]) -> str:
    if answer.get("ok") is True:
        return "landed" if answer.keys() == plain else "noted"
    reason = _REASON.fullmatch(str(answer.get("reason", "")))
    if not reason or answer.get("degraded") or reason[1] in _UNCONFIRMED:
        return "none"
    return reason[1]


def _numbers(answer: dict[str, Any], sent: Sent, seen: tuple[Reading, Reading]) -> dict[str, bool]:
    start, end = seen
    claim = start.claims[0][1] if len(start.claims) == 1 else None
    stored = {"version": end.version, "current_version": end.version, "captured_generation": claim}
    stored |= {"owner_generation": end.generation, "named": str(sent.epoch), "store": str(end.epoch)}
    given = {**answer, **answer.get("epochs", {})}
    return {name: given[name] == value for name, value in stored.items() if name in given}


def outcome(sent: Sent, said: dict[str, Any], seen: tuple[Reading, Reading]) -> Outcome:
    """``said`` is the agent's answer. ``seen`` is the store before the commit was let in, and after."""
    (start, end), answer = seen, said["answer"]
    whose = {start.content: "before", content_hash(sent.body): "its own"}
    counted = {why: count - start.refusals.get(why, 0) for why, count in end.refusals.items()}
    return Outcome(
        told=_told(answer, {"ok", "version"} if sent.checked else {"ok"}),
        named={None: "none", str(sent.epoch): "as read"}.get(said["sent"], "other"),
        numbers=_numbers(answer, sent, seen),
        reclaimed=answer.get("reclaimed") is True,
        version=end.version - start.version,
        generation=end.generation - start.generation,
        content=whose.get(end.content, "other"),
        counted={why: count for why, count in counted.items() if count},
        claims_kept=end.version != start.version or end.claims == start.claims,
    )


# --- what a round showed ----------------------------------------------------------------


@dataclass(frozen=True)
class Stopped:
    """What the round of a stopped writer showed.

    ``states``       the process's state right after the stop, and right before it went on
    ``early``        the answers that came in between
    ``beats``        the reads it was sent to show that it lives, and how many it answered
    ``waited_ms``    from the stop to the reclaim
    ``drift_ms``     how far the store's clock and the runner's came apart meanwhile
    ``epoch_moved``  whether the coordinator epoch did not stay the same
    ``held``         its two grants after the stop
    ``reclaimed``    the same two when the sweep had taken them, and its neighbour's,
                     which was sent the same reads and could answer them
    ``commits``      the two late ones, the neighbour's, and one of the same
                     writer ``again``, after a new read and a new grant
    """

    states: list[str]
    early: int
    beats: list[int]
    waited_ms: int
    drift_ms: int
    epoch_moved: bool
    held: dict[str, Grant]
    reclaimed: dict[str, Grant]
    commits: dict[str, Outcome]


@dataclass(frozen=True)
class Advanced:
    """What the round of an old coordinator epoch showed.

    ``exit``         the exit code of the operator's command
    ``rows``         how many advances the store recorded meanwhile, ``newest``
                     whether the last one is this round's, and ``epoch`` where
                     the number went
    ``epoch_moved``  whether it moved once more before the round ended
    ``held``         the grant the writer had on the one file it needs one for
    ``client_file``  whose content the shipped client's own file holds
    ``commits``      one ``before`` the advance, the three late ones, and one of
                     the same writer ``again``, after a new read
    """

    exit: int
    rows: int
    newest: str
    epoch: str
    epoch_moved: bool
    held: Grant
    client_file: str
    commits: dict[str, Outcome]


Played = TypeVar("Played", Stopped, Advanced)


def read_back(kind: type[Played], raw: dict[str, Any]) -> Played:
    """A round from a report."""
    grants = {
        name: Grant(**raw[name]) if "state" in raw[name] else {one: Grant(**each) for one, each in raw[name].items()}
        for name in ("held", "reclaimed")
        if name in raw
    }
    return kind(**{**raw, **grants, "commits": {name: Outcome(**one) for name, one in raw["commits"].items()}})


# --- verdicts ---------------------------------------------------------------------------


def _late(name: str, seen: Outcome, expected: Outcome) -> Verdict | None:
    """What is wrong with one late commit, or nothing."""
    if seen == expected:
        return None
    if seen.named != "as read":
        return Verdict(CANNOT_TELL, f"the {name} commit did not name the epoch it had read")
    if (seen.version, seen.content) != (0, "before") and not expected.version:
        return Verdict(REFUTED, f"the {name} commit changed the store")
    if expected.version and seen.version > expected.version:
        return Verdict(REFUTED, f"the store has more than the one {name} commit")
    if seen.told in ("none", "noted", "epoch_required", "cas_unissuable"):
        return Verdict(CANNOT_TELL, f"no usable answer to the {name} commit")
    if seen.told == "landed" and not seen.version:
        return Verdict(REFUTED, f"the {name} commit was reported and is not in the store")
    if replace(seen, reclaimed=expected.reclaimed) == expected:
        return Verdict(CANNOT_TELL, f"the answer to the {name} commit did not say that the grant was reclaimed")
    return Verdict(REFUTED, f"the {name} commit did not end as it must")


def worst(found: Iterable[Verdict]) -> Verdict:
    """The first that is refuted, or else the first that did not pass."""
    wrong = [one for one in found if one.word != PASSED]
    return next((one for one in wrong if one.word == REFUTED), wrong[0] if wrong else Verdict(PASSED, ""))


def judge_commits(commits: dict[str, Outcome], expected: dict[str, Outcome]) -> Verdict:
    return worst(wrong for name, one in expected.items() if (wrong := _late(name, commits[name], one)))


def first_missing(signs: Iterable[tuple[bool, str]]) -> str:
    return next((why for seen, why in signs if not seen), "")


def _stop_unseen(played: Stopped) -> str:
    """Which sign of the stop and of the reclaim is missing, or nothing."""
    both = {"ordinary": HELD, "checked": HELD}
    taken = {**dict.fromkeys(both, RECLAIMED), "neighbour": HELD}
    sent, answered = played.beats
    return first_missing((
        (played.states == ["T", "T"], "the writer was not seen stopped at both ends of the wait"),
        (played.early == 0, "the writer answered while it was stopped"),
        (played.held == both, "the writer did not hold both files after the stop"),
        (played.reclaimed == taken, "the sweep was not seen to take the writer's two files and no other"),
        (sent == answered > 0, "the writer did not answer every read it was sent"),
        (played.drift_ms <= _CLOCKS_APART_MS, "the store's clock and the runner's came apart"),
        (not played.epoch_moved, "the coordinator epoch moved"),
        (played.commits["neighbour"] == LANDED, "the neighbour's commit did not land"),
        (played.commits["again"] == LANDED, "the writer's commit under a new grant did not land"),
    ))


def _judge_stopped(played: Stopped, checked: Outcome) -> Verdict:
    if missing := _stop_unseen(played):
        return Verdict(CANNOT_TELL, missing)
    return judge_commits(played.commits, {"ordinary": NO_LONGER_HELD, "checked": checked})


def judge_stopped(played: Stopped) -> Verdict:
    """Both late commits are refused, and the store counts the one its generation check decided."""
    return _judge_stopped(played, OLD_GENERATION)


def judge_stopped_control(played: Stopped) -> Verdict:
    """Without the generation check the version-checked commit lands. The other
    one is refused still: the grant itself is gone."""
    return _judge_stopped(played, LANDED_CHECKED)


def _advance_unseen(played: Advanced) -> Verdict | None:
    """Which sign of the advance is missing, or nothing."""
    recorded = (played.rows, played.newest, played.epoch) == (1, "its own", "later")
    if played.exit == 0 and not recorded:
        return Verdict(REFUTED, "the command reported an advance that the store does not show")
    missing = first_missing((
        (recorded and played.exit in (0, 3), "the epoch was not seen to be advanced once"),
        (played.commits["before"] == LANDED_CHECKED, "the number was not good before the advance"),
        (played.held == HELD, "the writer did not hold its file when it committed"),
        (not played.epoch_moved, "the coordinator epoch moved once more"),
        (played.commits["again"] == LANDED_CHECKED, "the writer's commit after a new read did not land"),
    ))
    return Verdict(CANNOT_TELL, missing) if missing else None


def _judge_advanced(played: Advanced, expected: dict[str, Outcome], file: str) -> Verdict:
    if missing := _advance_unseen(played):
        return missing
    judged = judge_commits(played.commits, expected)
    told = played.commits["client"] == expected["client"]
    if judged.word != REFUTED and told and played.client_file != file:
        return Verdict(REFUTED, "the client's file does not hold what it was told")
    return judged


def judge_advanced(played: Advanced) -> Verdict:
    """All three late commits are refused, each counted once, and the client's file stays."""
    late = {"ordinary": OLD_EPOCH, "checked": OLD_EPOCH_CHECKED, "client": OLD_EPOCH_CLIENT}
    return _judge_advanced(played, late, SEED)


def judge_advanced_control(played: Advanced) -> Verdict:
    """Without the epoch check all three land."""
    late = {"ordinary": LANDED, "checked": LANDED_CHECKED, "client": LANDED_CHECKED}
    return _judge_advanced(played, late, "its own")


# --- playing a round --------------------------------------------------------------------


class Table:
    """Plays rounds against one coordinator, with the store's owner beside the database."""

    def __init__(self, one: Coordinators, owner: Agent, window: float) -> None:
        """``window`` is the one that the coordinator was given with :func:`limits`."""
        self.one, self.owner, self.window = one, owner, window
        self.at, self.on = one.hosts
        self._client: Agent | None = None

    @property
    def coordinator(self) -> Agent:
        return self.one.coordinators[self.at.label]

    def writer(self) -> Agent:
        return self.one.client(self.on, "drive", self.at)

    def client(self) -> Agent:
        """The shipped client, one for the whole leg."""
        self._client = self._client or self.one.client(self.on, "volume", self.at)
        return self._client

    def read(self, paths: dict[str, str]) -> dict[str, Reading]:
        return read_backend_counters(self.owner, self.one.store.schema, paths)

    def stopped(self, number: int) -> Stopped:
        return _StoppedRound(self, number).play()

    def advanced(self, number: int) -> Advanced:
        return _AdvancedRound(self, number).play()


def granted(answer: dict[str, Any]) -> bool:
    """Whether the coordinator gave the write grant: an answer can say yes and give none."""
    return answer.get("ok") is True and not answer.get("degraded")


def take(writer: Agent, path: str) -> None:
    """A read and the write grant, or an error."""
    writer.ask("read", path=path, hash=content_hash(SEED))
    if not granted(writer.ask("edit", path=path)["answer"]):
        raise HostFailed(f"{writer.name}: no write grant")


def commit_again(writer: Agent, path: str, read: Callable[[], Reading]) -> Outcome:
    """A commit of the same writer after a new read and a new grant."""
    start = read()
    take(writer, path)
    told = writer.ask("finish", path=path, hash=content_hash("again"))
    return outcome(Sent("again", start.epoch, checked=False), told, (start, read()))


class _StoppedRound:
    LATE = ("ordinary", "checked")

    def __init__(self, table: Table, number: int) -> None:
        self._table = table
        self._paths = {name: f"docs/plans/stopped-{number}-{name}.md" for name in (*self.LATE, "neighbour")}
        self._writer, self._neighbour = table.writer(), table.writer()
        # Started after the writer, so it ends before it and lets it go on.
        who = {name: self._writer.hello[name] for name in ("pid", "started")}
        self._stopper = table.one.agent(table.on, "park", **who)
        self._sent = 0

    def play(self) -> Stopped:
        for name, path in self._paths.items():
            take(self._neighbour if name == "neighbour" else self._writer, path)
        first = self._read()
        self._beat(self._writer.ask)
        states = [self._stopper.ask("stop")["state"]]
        held, began = self._read(), time.monotonic()
        lost = self._sent_and_reclaimed(first)
        ended, early = time.monotonic(), self._writer.unread()
        states.append(self._stopper.ask("resume")["was"])
        commits, answered = self._late_commits(lost)
        stored, waited = lost["checked"].clock - held["checked"].clock, ended - began
        return Stopped(
            states=states,
            early=early,
            beats=[self._sent, answered],
            waited_ms=round(waited * 1000),
            drift_ms=round(abs(stored - waited) * 1000),
            epoch_moved=self._read()["checked"].epoch != first["checked"].epoch,
            held={name: grant(first[name], held[name]) for name in self.LATE},
            reclaimed={name: grant(first[name], lost[name]) for name in self._paths},
            commits=commits,
        )

    def _read(self) -> dict[str, Reading]:
        return self._table.read(self._paths)

    def _beat(self, tell: Callable[..., Any]) -> None:
        """A sign of life for each file of the writer, by ``tell``, and for the neighbour's."""
        body = content_hash(SEED)
        for name in self.LATE:
            tell(do="beat", path=self._paths[name], hash=body)
        self._neighbour.ask("beat", path=self._paths["neighbour"], hash=body)

    def _sent_and_reclaimed(self, first: dict[str, Reading]) -> dict[str, Reading]:
        """Send both late commits and then signs of life, and wait until the
        store shows the reclaim, or for as long as this may take."""
        late = {"path": self._paths["ordinary"], "hash": content_hash(_LATE_BODY)}
        self._writer.send(do="finish", **late)
        self._writer.send(do="commit", **{**late, "path": self._paths["checked"]}, expected=1)
        until = time.monotonic() + _RECLAIMED_WITHIN_SEC
        while True:
            self._beat(self._writer.send)
            self._sent += len(self.LATE)
            time.sleep(self._table.window / 6)
            now = self._read()
            if all(grant(first[name], now[name]) != HELD for name in self.LATE) or time.monotonic() > until:
                return now

    def _late_commits(self, lost: dict[str, Reading]) -> tuple[dict[str, Outcome], int]:
        """Every commit of the round, and how many signs of life were answered."""
        # The neighbour first: its last sign of life gets older while the writer answers.
        neighbour = self._neighbour.ask("finish", path=self._paths["neighbour"], hash=content_hash(_LATE_BODY))
        said = {**{name: self._writer.answer() for name in self.LATE}, "neighbour": neighbour}
        answered = sum(bool(self._writer.answer()["answer"]) for _ in range(self._sent))
        epoch = lost["checked"].epoch
        end = self._read()
        commits = {
            name: outcome(Sent(_LATE_BODY, epoch, checked=name == "checked"), one, (lost[name], end[name]))
            for name, one in said.items()
        }
        # Only now: a new grant gives the writer a new claim on the file.
        commits["again"] = commit_again(self._writer, self._paths["ordinary"], lambda: self._read()["ordinary"])
        return commits, answered


class _AdvancedRound:
    def __init__(self, table: Table, number: int) -> None:
        self._table, self._reason = table, f"round {number}"
        names = ("before", "ordinary", "checked", "client")
        self._paths = {name: f"docs/plans/advanced-{number}-{name}.md" for name in names}
        self._writer, self._client = table.writer(), table.client()

    def play(self) -> Advanced:
        first = self._ready()
        before = self._commit("before", _LATE_BODY)
        good = self._read()
        code = self._table.coordinator.ask("advance", reason=self._reason)["exit"]
        moved = self._read()
        said = self._late()
        end = self._read()
        number = first["checked"].epoch
        commits = {
            name: outcome(Sent(_LATE_BODY, number, checked=name != "ordinary"), one, (moved[name], end[name]))
            for name, one in said.items()
        }
        commits["before"] = outcome(Sent(_LATE_BODY, number), before, (first["before"], good["before"]))
        commits["again"] = self._again(end["checked"])
        return Advanced(
            exit=code,
            **self._recorded(good["checked"], moved["checked"]),
            epoch_moved=end["checked"].epoch != moved["checked"].epoch,
            held=grant(first["ordinary"], moved["ordinary"]),
            client_file={_LATE_BODY: "its own", SEED: SEED}.get(said["client"]["body"], "other"),
            commits=commits,
        )

    def _read(self) -> dict[str, Reading]:
        return self._table.read(self._paths)

    def _ready(self) -> dict[str, Reading]:
        """The writer reads its three files and takes a grant on one, the client reads the fourth."""
        for name in ("before", "checked"):
            self._writer.ask("read", path=self._paths[name], hash=content_hash(SEED))
        take(self._writer, self._paths["ordinary"])
        if self._client.ask("seed", path=self._paths["client"], body=SEED) != {"body": SEED, "version": 1}:
            raise HostFailed(f"{self._client.name}: it did not read version 1")
        return self._read()

    def _commit(self, name: str, body: str, expected: int = 1) -> dict[str, Any]:
        return self._writer.ask("commit", path=self._paths[name], expected=expected, hash=content_hash(body))

    def _late(self) -> dict[str, dict[str, Any]]:
        path = self._paths["client"]
        number = self._client.ask("held", path=path, expected=1)["number"]
        return {
            "ordinary": self._writer.ask("finish", path=self._paths["ordinary"], hash=content_hash(_LATE_BODY)),
            "checked": self._commit("checked", _LATE_BODY),
            "client": {**self._client.ask("commit", path=path, expected=1, body=_LATE_BODY), "sent": number},
        }

    def _again(self, end: Reading) -> Outcome:
        path = self._paths["checked"]
        self._writer.ask("read", path=path, hash=content_hash(SEED))
        said = self._commit("checked", "again", expected=end.version)
        return outcome(Sent("again", end.epoch), said, (end, self._read()["checked"]))

    def _recorded(self, before: Reading, now: Reading) -> dict[str, Any]:
        """What the store shows of the advance."""
        newest = now.advances[-1] if now.advances else None
        order = (now.epoch > before.epoch) - (now.epoch < before.epoch)
        return {
            "rows": len(now.advances) - len(before.advances),
            "newest": "its own" if newest == [now.epoch, self._reason] else "other",
            "epoch": ("same", "later", "earlier")[order],
        }
