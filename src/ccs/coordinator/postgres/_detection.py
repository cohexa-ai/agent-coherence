# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's foreign-write detection: this registry's detector run, the
notes of runs with nothing to watch, and each artifact's counts and edge. Each
write is one call to the store and each read one tenant-scoped statement.
Times are the caller's, in the caller's clock; the store never stamps its
own. Counts and edges are kept per artifact, as the SQLite registry keeps
them, so every coordinator on a tenant shares one edge per artifact, and a
read of the runs lists every coordinator's runs on the tenant."""

from __future__ import annotations

from uuid import UUID, uuid4

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import FOREIGN_WRITE_COLUMNS
from ccs.coordinator.postgres._wire import _key, _require_int
from ccs.coordinator.registry_protocol import FOREIGN_WRITE_OUTCOMES, DetectionRun, UncoverableRun

_SQL_DETECTION_RUNS = (
    "SELECT run_id, first_tick_unix, last_tick_unix, tick_count, covered_count "
    "FROM {sch}.foreign_write_observations WHERE tenant_id = %s ORDER BY first_tick_unix"
)
_SQL_UNCOVERABLE_RUNS = (
    "SELECT run_id, reason, observed_at_unix FROM {sch}.foreign_write_uncoverable "
    "WHERE tenant_id = %s ORDER BY observed_at_unix"
)
_SQL_DETECTION_EDGES = (
    "SELECT artifact_id FROM {sch}.foreign_write_counters WHERE tenant_id = %s AND last_counted_hash <> ''"
)
# The counter columns named through the outcome map the record function's
# CASE uses, in the order the totals pair them with their outcomes.
_SQL_FOREIGN_WRITE_TOTALS = (
    "SELECT artifact_id, " + ", ".join(FOREIGN_WRITE_COLUMNS.values()) + " "
    "FROM {sch}.foreign_write_counters WHERE tenant_id = %s"
)

_CALL_RECORD_TICK = "SELECT {sch}.record_detection_tick(%s, %s, %s, %s)"
_CALL_RECORD_UNCOVERABLE = "SELECT {sch}.record_detection_uncoverable(%s, %s, %s, %s)"
_CALL_RECORD_FOREIGN_WRITE = "SELECT {sch}.record_foreign_write(%s, %s, %s, %s)"
_CALL_CLEAR_EDGES = "SELECT {sch}.clear_detection_edges(%s, %s)"


def _new_run_id() -> str:
    """A fresh detector run id, minted with no I/O: nothing is written under
    it until the run's first tick, so a registry whose detector never ticks
    leaves no run behind."""
    return uuid4().hex


def _known_outcome(outcome: str) -> str:
    """``outcome`` when it is one of the shipped three; ``ValueError`` before
    anything is sent otherwise, as the shipped registries refuse it."""
    if outcome not in FOREIGN_WRITE_OUTCOMES:
        raise ValueError(f"unknown foreign-write outcome {outcome!r}; expected one of {FOREIGN_WRITE_OUTCOMES}")
    return outcome


class _DetectionMixin(_ConnectionMixin):
    """Detector runs, uncoverable notes, foreign-write counts and edges. The
    composing class's constructor mints the first run id."""

    _detection_run_id: str

    def record_detection_tick(self, now_unix: float, *, covered_count: int = 0) -> None:
        """Record one tick of this registry's run at ``now_unix``, the
        caller's clock, in one call: the first opens the run, a later one
        extends it, and the run keeps the most artifacts a tick covered."""
        covered = _require_int("covered_count", covered_count)
        # The run id is read under the lock, so a tick and a close on this
        # registry are ordered: a tick sent after a close lands on the new run.
        with self._lock:
            self._mutate(_CALL_RECORD_TICK, None, (self._detection_run_id, now_unix, covered))

    def close_detection_run(self) -> None:
        """End this registry's run and open a fresh one, writing nothing: the
        next tick starts the new run, so a gap between the two stays visible."""
        with self._lock:
            self._detection_run_id = _new_run_id()

    def record_detection_uncoverable(self, reason: str, now_unix: float) -> None:
        """Note that this registry's run found nothing it could ever watch,
        in one call; a second note on the same run replaces the first."""
        with self._lock:
            self._mutate(_CALL_RECORD_UNCOVERABLE, None, (self._detection_run_id, reason, now_unix))

    def detection_runs(self) -> list[DetectionRun]:
        """Every run recorded on the tenant, by any coordinator, oldest first;
        empty when no detector has ticked there."""
        rows = self._read(_SQL_DETECTION_RUNS)
        return [
            DetectionRun(run_id=run, first_tick_unix=first, last_tick_unix=last, tick_count=ticks, covered_count=most)
            for run, first, last, ticks, most in rows
        ]

    def detection_uncoverable(self) -> list[UncoverableRun]:
        """Every uncoverable note on the tenant, earliest first."""
        return [
            UncoverableRun(run_id=run, reason=reason, observed_at_unix=observed_at)
            for run, reason, observed_at in self._read(_SQL_UNCOVERABLE_RUNS)
        ]

    def record_foreign_write(self, artifact_id: UUID, outcome: str, disk_hash: str) -> bool:
        """Count one newly observed disk content of the artifact under
        ``outcome`` and return True, or return False when the artifact's edge
        already holds this content and outcome, in one call. An outcome
        outside the shipped three raises ``ValueError`` before anything is
        sent."""
        known = _known_outcome(outcome)
        ((counted,),) = self._mutate(_CALL_RECORD_FOREIGN_WRITE, artifact_id, (_key(artifact_id), known, disk_hash))
        return counted

    def artifacts_with_detection_edge(self) -> set[UUID]:
        """The artifacts on the tenant whose edge holds a counted content."""
        return {UUID(hex=artifact) for (artifact,) in self._read(_SQL_DETECTION_EDGES)}

    def clear_detection_edges(self, artifact_ids: list[UUID]) -> None:
        """Clear the edge of each named artifact, in one call, leaving its
        counts; an empty list sends nothing."""
        if not artifact_ids:
            return
        self._mutate(_CALL_CLEAR_EDGES, None, ([_key(artifact_id) for artifact_id in artifact_ids],))

    def foreign_write_totals(self) -> dict[UUID, dict[str, int]]:
        """Each artifact's counts by outcome on the tenant, zero buckets left
        out; empty when nothing was counted."""
        outcomes = tuple(FOREIGN_WRITE_COLUMNS)
        totals: dict[UUID, dict[str, int]] = {}
        for artifact, *counts in self._read(_SQL_FOREIGN_WRITE_TOTALS):
            named = {outcome: count for outcome, count in zip(outcomes, counts) if count}
            if named:
                totals[UUID(hex=artifact)] = named
        return totals
