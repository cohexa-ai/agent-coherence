# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the binding does when a commit's answer is lost.

A connection that ends between a commit and its answer leaves the caller with
three cases that look the same: the commit landed, it did not, or it is still on
its way to the server or waiting there for a lock. Reading the store does not
tell them apart, and the same request sent again would be refused by its own
first landing. So every attempt carries a token of its own, and after a lost
answer the store is asked, on a new connection, to cancel that token. It answers
that the commit landed, or it makes sure that it never does. In the second case
the commit is sent again under a new token, and the store's answer to that is the
caller's.

All of it happens under the registry's lock, within the config's
``lost_commit_timeout_ms`` and the one statement or connect that is open when the
time ends. A connect has at least two seconds for each address of the server.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from itertools import groupby
from operator import itemgetter
from typing import Any, NamedTuple
from uuid import UUID, uuid4

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import OUTCOME_CANCELLED, OUTCOME_RECORDED
from ccs.coordinator.postgres._wire import COMMIT_CANCELLED, PostgresBindingError, _Call, _key, _Kind
from ccs.core.exceptions import CasIndeterminate, CasRetryable

# The binding logs under its public module's name, wherever the code sits.
logger = logging.getLogger("ccs.coordinator.postgres.registry")

_CALL_CANCEL_COMMIT = "SELECT outcome FROM {sch}.cancel_commit(%s, %s, %s)"
# The artifacts a commit wrote as they are now, a row for each copy that is not
# valid any more, or one row without an agent.
_SQL_ENDED_COPIES = (
    "SELECT a.artifact_id, a.name, a.version, a.size_tokens, s.agent "
    "FROM {sch}.artifacts a LEFT JOIN {sch}.agent_states s "
    "ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.state = 'INVALID' "
    "WHERE a.tenant_id = %s AND a.artifact_id = ANY(%s) ORDER BY a.artifact_id, s.agent"
)

# How long to wait before the store is asked again, or sent the commit again.
_PAUSE_SEC = 0.05


class _Landed(NamedTuple):
    """One artifact that a commit wrote before its answer was lost.

    ``size_tokens`` is None once a later commit has moved the artifact on.
    ``ended`` has every other agent whose copy is not valid now: those that the
    commit ended, but for any that read the artifact again since, and perhaps some
    that something else ended."""

    artifact: str
    version: int
    name: str
    size_tokens: int | None
    ended: list[str]


@dataclass(frozen=True)
class _Commit:
    """A commit that can be sent more than once: ``params`` takes one new token
    for each artifact in ``expected``, which maps its key to the version it is
    committed off. ``won`` makes the row that the store answers a win of one
    artifact with, for a commit that landed unheard."""

    template: str
    about: object
    agent_id: UUID | str
    expected: Mapping[str, int]
    params: Callable[[list[str]], tuple[object, ...]]
    won: Callable[[_Landed], tuple[Any, ...]]

    def landed(self, rows: Iterable[tuple[Any, ...]]) -> list[_Landed]:
        """What the commit wrote, from the rows of ``_SQL_ENDED_COPIES``."""
        committer = _key(self.agent_id)
        found = []
        for (artifact, name, version, size), copies in groupby(rows, key=itemgetter(0, 1, 2, 3)):
            wrote = self.expected[artifact] + 1
            ended = [agent for *_, agent in copies if agent not in (None, committer)]
            found.append(_Landed(artifact, wrote, name, size if version == wrote else None, ended))
        return found


class _LostCommitMixin(_ConnectionMixin):
    """The one way a version-checked commit is sent."""

    def _commit(self, commit: _Commit) -> list[tuple[Any, ...]]:
        """The store's rows for ``commit``. The store is asked about a lost answer
        (see the module), and nothing is sent again after the caller's ``abort`` is
        set or the time has run out: then it raises ``CasRetryable``, cause
        ``commit_cancelled``, and the commit never lands. ``CasIndeterminate`` is
        raised when the store did not say in time all that a win's answer has, when
        the artifact is gone, and when the store is one this registry refuses."""
        deadline = None
        with self._lock:
            while True:
                tokens = [uuid4().hex for _ in commit.expected]
                try:
                    return self._mutate(commit.template, commit.about, commit.params(tokens))
                except CasIndeterminate:
                    deadline = deadline or time.monotonic() + self._config.lost_commit_timeout_ms / 1000
                    outcome, rows = self._cancel(commit, tokens[0], deadline)
                    says = outcome or "nothing"
                    logger.warning("the answer to a commit of %s was lost; the store says: %s", commit.about, says)
                    if rows:
                        return rows
                    if outcome != OUTCOME_CANCELLED:
                        raise
                time.sleep(_PAUSE_SEC)
                if self._is_aborted() or time.monotonic() >= deadline:
                    raise CasRetryable(commit.about, COMMIT_CANCELLED)

    def _cancel(self, commit: _Commit, token: str, deadline: float) -> tuple[str | None, list[tuple[Any, ...]]]:
        """What the store says of the attempt that carried ``token``, None when it
        does not say, and the rows of a win, none when they cannot be had. One
        token is enough: a batch lands whole or not at all."""
        ((outcome,),) = self._ask(_CALL_CANCEL_COMMIT, (next(iter(commit.expected)), token), deadline) or ((None,),)
        if outcome != OUTCOME_RECORDED:
            return outcome, []
        landed = commit.landed(self._ask(_SQL_ENDED_COPIES, (list(commit.expected),), deadline))
        is_whole = len(landed) == len(commit.expected)
        return outcome, [commit.won(artifact) for artifact in landed] if is_whole else []

    def _ask(self, template: str, params: tuple[object, ...], deadline: float) -> list[tuple[Any, ...]]:
        """The rows of a statement that can be sent twice, asked again until the
        store answers. No rows when it did not in time, or when it refused: a
        failure on the way says nothing about the commit."""
        call = _Call(_Kind.READ, None, self._sql(template), (self._config.tenant, *params))
        while time.monotonic() < deadline:
            try:
                return self._send(self._live_connection(deadline), call)
            except CasRetryable as failed:
                logger.debug("the store did not tell about a lost commit: %s", failed.cause)
                time.sleep(_PAUSE_SEC)
            except PostgresBindingError as refused:
                logger.warning("the store cannot tell about a lost commit: %s", refused)
                break
        return []
