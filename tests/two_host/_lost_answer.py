# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""One round of the lost answer test, and the verdict on it. Not a test module.

The second coordinator reaches the store through a relay on its own host. A
writer there commits twice, on the ordinary route and on the one that names the
version. Each time the store carries the commit out, the relay keeps the answer,
and the link closes with the answer unsent. The coordinator has to ask the store
what became of the commit, and tell its writer that it won.

A round counts only when the store was seen to hold the commit while its answer
was kept: a commit that never arrived and was sent once more is told the same.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from tests.two_host._dead_holder import saw_the_fault
from tests.two_host._fence import (
    LANDED,
    LANDED_CHECKED,
    Outcome,
    Reading,
    Sent,
    first_missing,
    judge_commits,
    outcome,
    read_backend_counters,
    take,
)
from tests.two_host._hosts import Agent
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, SEED, Verdict, content_hash
from tests.two_host._setup import Coordinators, execute

ROUNDS = 3
# The coordinator gives the whole request 4 s.
_KEPT_AT_MOST_MS = 2_000
_BODY = "answer lost"
# What each route asks the store to do. It asks what became of a commit with the last one.
CALLS = {"ordinary": "commit_held", "checked": "commit_cas"}
LOOK_UP = "cancel_commit"
# Refused as if somebody else had won, with the version that its own commit made.
REFUSED_ITS_OWN = Outcome(
    "version_mismatch", numbers={"current_version": True}, version=1, content="its own", counted={"version_mismatch": 1}
)


@dataclass(frozen=True)
class Cut:
    """What became of one commit whose answer was lost.

    ``met``      whether the relay saw the commit go through and kept its answer
    ``kept_ms``  for how long, and ``looked_ms`` how long the look at the store in between took
    ``version``  how far the file's version had moved meanwhile, and ``content``
                 whose content the store held
    ``logged``   whether the store had logged this one commit, for that version
    ``early``    how many answers the writer had by then
    ``calls``    the commits that the relay passed on, and the questions about them
    """

    met: bool
    kept_ms: int
    looked_ms: int
    version: int
    content: str
    logged: bool
    early: int
    calls: list[str]


@dataclass(frozen=True)
class Lost:
    """What the round of two lost answers showed, by route."""

    cuts: dict[str, Cut]
    commits: dict[str, Outcome]


def read_back(raw: dict[str, Any]) -> Lost:
    """A round from a report."""
    kinds = {"cuts": Cut, "commits": Outcome}
    return Lost(**{key: {name: kind(**one) for name, one in raw[key].items()} for key, kind in kinds.items()})


# --- verdicts ---------------------------------------------------------------------------


def _uncut(name: str, cut: Cut) -> str:
    """Which sign that the answer was lost after the commit is missing, or nothing."""
    return first_missing((
        (cut.met, f"the relay did not meet the {name} commit"),
        ((cut.version, cut.content) == (1, "its own") and cut.logged, f"the store did not hold the {name} commit yet"),
        (cut.early == 0, f"the {name} commit was answered while its answer was kept"),
        (cut.looked_ms <= cut.kept_ms, f"the look at the store outlasted the {name} commit's answer"),
        (cut.kept_ms < _KEPT_AT_MOST_MS, f"the answer to the {name} commit was kept for too long"),
    ))


def judge_lost(played: Lost) -> Verdict:
    """Both writers are told that they won, and the store has each commit once."""
    if missing := next(filter(None, (_uncut(name, cut) for name, cut in played.cuts.items())), ""):
        return Verdict(CANNOT_TELL, missing)
    judged = judge_commits(played.commits, {"ordinary": LANDED, "checked": LANDED_CHECKED})
    asked_once = all(cut.calls == [CALLS[name], LOOK_UP] for name, cut in played.cuts.items())
    if judged.word == PASSED and not asked_once:
        return Verdict(CANNOT_TELL, "the relay did not see one commit and one question about it")
    return judged


def judge_forgetful(played: Lost) -> Verdict:
    """The store says of every commit that it never came. The writer that names
    the version is then refused because of its own commit."""
    found = saw_the_fault(judge_lost(played), "the checked commit did not end as it must")
    if found.word == PASSED and played.commits["checked"] != REFUSED_ITS_OWN:
        return Verdict(REFUTED, "the checked commit was not refused because of itself")
    return found


# --- playing a round --------------------------------------------------------------------

_LOGGED = """
SELECT count(*), bool_and(t.won_version = a.version AND t.commit_token = a.commit_token)
FROM {schema}.commit_tokens t JOIN {schema}.artifacts a USING (tenant_id, artifact_id) WHERE a.name = %s"""


class CutStage:
    """Two coordinators on one tenant, the second one behind a relay on its own host."""

    def __init__(self, two: Coordinators, owner: Agent) -> None:
        (at, on), store = two.hosts, two.store
        self.two, self._owner, self._schema = two, owner, store.schema
        two.start(at)
        # A coordinator takes a plain link to its store on loopback only.
        here, tls = "127.0.0.1", None
        if store.tls:
            here, certs = on.address.reveal(), f"{on.folder}/certs"
            tls = {"certificate": f"{certs}/server.pem", "key": f"{certs}/server.key", "ca": f"{certs}/ca.pem"}
        self._relay = two.agent(on, "relay", server=store.server, listen=here, tls=tls)
        behind = store.behind(here, self._relay.hello["port"])
        two.start(on, first=two.pin, environment=behind.environment(on))
        self._writer = two.client(on, "drive", on)

    def lost(self, number: int) -> Lost:
        """One commit on each route. The relay names a call by the statement's
        text, which the driver leaves out after a few uses on one connection.
        Each lost answer ends the connection, so it never comes to that."""
        cuts, commits = {}, {}
        for name in CALLS:
            cuts[name], commits[name] = self._cut(name, f"docs/plans/lost-{number}-{name}.md")
        return Lost(cuts, commits)

    def _cut(self, name: str, path: str) -> tuple[Cut, Outcome]:
        writer, relay, checked = self._writer, self._relay, name == "checked"
        if checked:  # this route refuses a writer that holds the write grant
            writer.ask("read", path=path, hash=content_hash(SEED))
        else:
            take(writer, path)
        start = self._read(path)
        relay.ask("lose", function=CALLS[name])
        body = content_hash(_BODY)
        writer.send(path=path, hash=body, **({"do": "commit", "expected": 1} if checked else {"do": "finish"}))
        met = relay.ask("met")["met"]
        began = time.monotonic()
        meanwhile, logged, early = self._read(path), self._logged(path), writer.unread()
        looked = time.monotonic() - began
        kept = relay.ask("let_go")["kept"]
        said = writer.answer()
        end = self._read(path)
        cut = Cut(
            met=met and kept is not None,
            kept_ms=round((kept or 0) * 1000),
            looked_ms=round(looked * 1000),
            version=meanwhile.version - start.version,
            content={start.content: "before", body: "its own"}.get(meanwhile.content, "other"),
            logged=logged,
            early=early,
            calls=relay.ask("seen")["calls"],
        )
        return cut, outcome(Sent(_BODY, start.epoch, checked), said, (start, end))

    def _read(self, path: str) -> Reading:
        return read_backend_counters(self._owner, self._schema, {"it": path})["it"]

    def _logged(self, path: str) -> bool:
        """Whether the store's log has one commit of this file, and it is the one that made this version."""
        return execute(self._owner, _LOGGED.format(schema=self._schema), path) == [["1", "True"]]
