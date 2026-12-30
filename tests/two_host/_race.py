# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""One round of a commit race, and the verdict on it. Not a test module.

A round is written down as plain facts (:class:`Round`) that hold no address,
no id and no content, so the same judges run on a round just played and on
one read back from a report.

There are three verdicts, and only ``PASSED`` lets a run through:

``PASSED``       both clients got a typed answer, and the store agrees with them
``REFUTED``      both got a typed answer, and something is wrong
``CANNOT_TELL``  an answer is missing, or the two commits were not seen to
                 overlap in the store. A cut link gives this even when the
                 store shows one clean winner
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from tests.two_host._hosts import Agent, CannotTell, HostFailed
from tests.two_host._setup import Pair, execute

PASSED, REFUTED, CANNOT_TELL = "passed", "refuted", "cannot tell"
# How many rounds each leg of a two-host run plays. A leg with any other count is not judged.
ROUNDS = 20
SEED, AS_STORED = "seed", "as stored"
_TYPED_REASON = re.compile(r"[a-z][a-z_]*")
_NO_ANSWER = {"answer": "none"}
_LOST = {"ok": False, "reason": "version_mismatch", "current_version": 2}


class Verdict(NamedTuple):
    word: str
    why: str


class Refuted(AssertionError):
    """Something is wrong, and both clients' answers were in."""


def settle(verdict: Verdict) -> None:
    """Fail a test with an error that says which of the two it was."""
    if verdict.word == REFUTED:
        raise Refuted(verdict.why)
    if verdict.word != PASSED:
        raise CannotTell(verdict.why)


@dataclass(frozen=True)
class Round:
    """What one round showed. Clients are named by the host they ran on.

    ``answers``         what each client was told
    ``stored_version``  the store's version afterwards
    ``stored_from``     whose content the store holds, or ``None`` for neither
    ``refusals``        the ``version_mismatch`` refusals the store counted
    ``waited_ms``       when each coordinator's commit was seen waiting in the
                        store, for those seen from the address they should have
    ``reads``           whether a fresh session on each coordinator is told the
                        store's version and content
    ``files``           whose content each client's own file holds
    """

    answers: dict[str, dict[str, Any]]
    stored_version: int | None
    stored_from: str | None
    refusals: int
    waited_ms: dict[str, int] = field(default_factory=dict)
    reads: dict[str, str] = field(default_factory=dict)
    files: dict[str, str] = field(default_factory=dict)


def typed(answer: dict[str, Any] | None) -> dict[str, Any]:
    """A commit's answer as a closed shape. A win without a version (a path
    nobody tracks), a refusal in prose, an unconfirmed commit and a lost
    connection all say nothing about who won."""
    if answer and answer.get("ok") is True and type(answer.get("version")) is int:
        return {"ok": True, "version": answer["version"]}
    reason = (answer or {}).get("reason")
    known = isinstance(reason, str) and _TYPED_REASON.fullmatch(reason) and reason != "commit_unconfirmed"
    if answer and answer.get("ok") is False and known and type(answer.get("current_version")) is int:
        return {"ok": False, "reason": reason, "current_version": answer["current_version"]}
    return dict(_NO_ANSWER)


# --- verdicts ---------------------------------------------------------------------------


def _unanswered(played: Round) -> Verdict | None:
    missing = sorted(name for name, answer in played.answers.items() if "ok" not in answer)
    if missing or len(played.answers) != 2:
        return Verdict(CANNOT_TELL, f"no answer on {', '.join(missing) or 'one side'}")
    return None


def _one_winner(played: Round) -> str:
    """What is wrong with a round that must have one winner, or an empty string."""
    winners = [name for name, answer in played.answers.items() if answer["ok"]]
    if len(winners) != 1:
        return f"{len(winners)} winners"
    winner = winners[0]
    loser = next(name for name in played.answers if name != winner)
    if played.answers[winner]["version"] != 2 or played.answers[loser] != _LOST:
        return "an answer names the wrong version or reason"
    if (played.stored_version, played.stored_from) != (2, winner):
        return "the store does not hold the winner's content at the winner's version"
    if not _read_as_stored(played):
        return "a fresh session is not told what the store holds"
    return ""


def _read_as_stored(played: Round) -> bool:
    return len(played.reads) == 2 and set(played.reads.values()) == {AS_STORED}


def _overlapped(played: Round) -> bool:
    return len(played.waited_ms) == 2


def judge_forced(played: Round) -> Verdict:
    """Both commits waited in the store at once: one wins, the store refuses the other and counts it."""
    if missing := _unanswered(played):
        return missing
    if wrong := _one_winner(played):
        return Verdict(REFUTED, wrong)
    if not _overlapped(played):
        return Verdict(CANNOT_TELL, "the two commits were not both seen waiting")
    if played.refusals != 1:
        return Verdict(REFUTED, f"the store counted {played.refusals} refusals, not one")
    return Verdict(PASSED, "")


def judge_client(played: Round) -> Verdict:
    """The shipped client, not forced: it may refuse on its own before it asks the store."""
    if missing := _unanswered(played):
        return missing
    if wrong := _one_winner(played):
        return Verdict(REFUTED, wrong)
    winner = played.stored_from
    kept = {name: "its own" if name == winner else SEED for name in played.answers}
    if played.files != kept:
        return Verdict(REFUTED, "a client's file does not hold what it was told")
    if played.refusals not in (0, 1):
        return Verdict(REFUTED, f"the store counted {played.refusals} refusals")
    return Verdict(PASSED, "")


def judge_control(played: Round) -> Verdict:
    """Without the version check the same race must lose the first write."""
    if missing := _unanswered(played):
        return missing
    if not _overlapped(played):
        return Verdict(CANNOT_TELL, "the two commits were not both seen waiting")
    versions = {answer.get("version"): name for name, answer in played.answers.items() if answer["ok"]}
    if set(versions) != {2, 3}:
        return Verdict(REFUTED, "the control did not let both writes through")
    stored = (played.stored_version, played.stored_from, played.refusals)
    if stored != (3, versions[3], 0) or not _read_as_stored(played):
        return Verdict(REFUTED, "the control did not end with the second write alone")
    return Verdict(PASSED, "")


def play_leg(play: Callable[[int], Any], judge: Callable[[Any], Verdict], expected: int = ROUNDS) -> list[Any]:
    """The rounds of a leg. A refuted one is the last: a host that fails later must not hide it."""
    rounds: list[Any] = []
    while len(rounds) < expected and not (rounds and judge(rounds[-1]).word == REFUTED):
        rounds.append(play(len(rounds)))
    return rounds


def judge_leg(rounds: Sequence[Any], judge: Callable[[Any], Verdict], expected: int = ROUNDS) -> Verdict:
    """One verdict for a whole leg. A refuted round outranks one that cannot tell, and a leg cut short."""
    verdicts = [(number, judge(played)) for number, played in enumerate(rounds, 1)]
    for number, verdict in verdicts:
        if verdict.word == REFUTED:
            return Verdict(REFUTED, f"round {number}: {verdict.why}")
    if len(rounds) != expected or not expected:
        return Verdict(CANNOT_TELL, f"{len(rounds)} rounds, not {expected}")
    for number, verdict in verdicts:
        if verdict.word == CANNOT_TELL:
            return Verdict(CANNOT_TELL, f"round {number}: {verdict.why}")
    return Verdict(PASSED, "")


# --- playing a round --------------------------------------------------------------------


def content_hash(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


class Table:
    """Plays rounds on one pair, with the store's owner beside the database."""

    def __init__(self, pair: Pair, owner: Agent, addresses: dict[str, str]) -> None:
        """``addresses``: where the store must see each host's coordinator."""
        self._pair, self._owner, self._addresses = pair, owner, addresses

    def forced(self, path: str) -> Round:
        """Read on both sides, hold the row a commit needs, commit on both
        sides, and let go once both commits are seen waiting for it."""
        bodies = {name: f"{name} {path}" for name in self._pair.drivers}
        for name, driver in self._pair.drivers.items():
            seen = driver.ask("read", path=path, hash=content_hash(SEED))
            if seen["version"] != 1:
                raise HostFailed(f"the driver on {name} did not read version 1")
        row = self._artifact(path)
        self._owner.send(do="hold", schema=self._pair.store.schema, names=list(self._addresses), row=row)
        if self._owner.answer() != {"held": True}:
            raise HostFailed("the anchor row was not there to hold")
        for name, driver in self._pair.drivers.items():
            driver.send(do="commit", path=path, expected=1, hash=content_hash(bodies[name]))
        held = self._owner.answer()["waiting"]
        answers = {name: self._late(driver).get("answer") for name, driver in self._pair.drivers.items()}
        waited = {name: ms for name, (address, ms) in held.items() if address == self._addresses[name]}
        return self._written_down(path, answers, bodies, waited_ms=waited)

    def with_client(self, path: str, clients: dict[str, Agent]) -> Round:
        """The shipped client on both sides, started together and not held."""
        bodies = {name: f"{name} {path}" for name in clients}
        for name, client in clients.items():
            if client.ask("seed", path=path, body=SEED) != {"body": SEED, "version": 1}:
                raise HostFailed(f"the client on {name} did not read version 1")
        for name, client in clients.items():
            client.send(do="commit", path=path, expected=1, body=bodies[name])
        got = {name: self._late(client) for name, client in clients.items()}
        whose = {name: {bodies[name]: "its own", SEED: SEED}.get(one.get("body"), "other") for name, one in got.items()}
        return self._written_down(path, {name: one.get("answer") for name, one in got.items()}, bodies, files=whose)

    @staticmethod
    def _late(client: Agent) -> dict[str, Any]:
        """An answer, or nothing when it does not come: that is for the judge."""
        try:
            return client.answer()
        except HostFailed:
            return {}

    def _artifact(self, path: str) -> list[str]:
        schema = self._pair.store.schema
        rows = execute(self._owner, f"SELECT tenant_id, artifact_id FROM {schema}.artifacts WHERE name = %s", path)
        if len(rows) != 1:
            raise HostFailed(f"the store has {len(rows)} artifacts for one path")
        return rows[0]

    def _written_down(self, path: str, answers: dict[str, Any], bodies: dict[str, str], **seen: Any) -> Round:
        schema, artifact = self._pair.store.schema, self._artifact(path)[1]
        stored = f"SELECT version, content_hash FROM {schema}.artifacts WHERE artifact_id = %s"
        ((version, stored_hash),) = execute(self._owner, stored, artifact)
        counted = f"SELECT coalesce(sum(count), 0) FROM {schema}.conflict_counters WHERE artifact_id = %s AND reason = %s"
        ((refusals,),) = execute(self._owner, counted, artifact, "version_mismatch")
        hashes = {content_hash(body): name for name, body in bodies.items()}
        whose = hashes.get(stored_hash)
        return Round(
            answers={name: typed(answer) for name, answer in answers.items()},
            stored_version=int(version),
            stored_from=whose,
            refusals=int(refusals),
            reads=self._fresh_reads(path, bodies, (int(version), whose)),
            **seen,
        )

    def _fresh_reads(self, path: str, bodies: dict[str, str], stored: tuple[int, str | None]) -> dict[str, str]:
        """What a new session on each coordinator is told about each body. A
        coordinator that could not ask the store names no version."""
        version, whose = stored
        told = {}
        for name, driver in self._pair.drivers.items():
            differs = {}
            for one, body in bodies.items():
                seen = driver.ask("read", path=path, hash=content_hash(body), fresh=True)
                if seen["version"] is None:
                    raise HostFailed(f"the driver on {name} was told no version")
                differs[one] = (seen["version"], seen["differs"])
            told[name] = AS_STORED if differs == {one: (version, one != whose) for one in bodies} else "other"
        return told
