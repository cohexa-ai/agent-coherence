# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Every reader that compares a stored heartbeat, grant or reclaim time with
the time now reads that time from the clock the stamps are on.

A coordinator runs here on its SQLite store, and its registry is then made to
answer as one whose store keeps the time, on a clock hours away from this
host's. A reader that still used the host's clock would call a live agent
quiet, or a quiet one live. ``tests/coordinator/test_postgres_liveness.py``
runs the same readers over a real store.
"""

from __future__ import annotations

import logging
import subprocess
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.foreign_write_detector import run_detection_pass
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, _sweep_stable_grants
from ccs.cli._coherence_client import get, post, resolve_endpoint
from ccs.coordinator.backend_contract import BACKEND_SOURCED_LIVENESS
from ccs.coordinator.postgres._wire import PostgresBindingError
from ccs.core.exceptions import CasRetryable
from ccs.core.states import MESIState
from ccs.core.substrate import sha256_hex
from tests.coordinator_helpers import serve_in_process

_PLAN, _NOTES = "data/plan.md", "data/notes.md"
_RECORDED, _ON_DISK = b"v1\n", b"v1\nbytes nobody committed\n"
_DAY = 86_400
_SHIFTS = [pytest.param(-2 * _DAY, id="store-behind"), pytest.param(2 * _DAY, id="store-ahead")]
# A session has a write in flight while its last heartbeat is at most 5 seconds
# old; the detector allows one sweep interval more.
_ACTIVE, _QUIET = 1, 60
_CFG = LifecycleConfig(grant_heartbeat_timeout_sec=1, grant_max_hold_sec=999_999_999)


def _unreachable() -> int:
    raise CasRetryable(None, "08006")


def _closed() -> int:
    raise PostgresBindingError("the registry is closed")


_FAULTS = [pytest.param(_unreachable, id="unreachable"), pytest.param(_closed, id="closed")]


@dataclass
class _StoreTime:
    """A registry's store clock, ``shift`` seconds from this host's and
    standing still, and how often it was read."""

    shift: int
    reads: list[int] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.now = int(time.time()) + self.shift

    def __call__(self) -> int:
        self.reads.append(self.now)
        return self.now


@dataclass(frozen=True)
class _Desk:
    server: CoordinatorHTTPServer
    monkeypatch: pytest.MonkeyPatch

    @property
    def registry(self):
        return self.server.registry

    def keep_time_in_the_store(self, clock: Callable[[], int], due: tuple[tuple[UUID, UUID], ...] = ()) -> None:
        """From here the registry says its store keeps the time, reads it from
        ``clock``, and reclaims exactly the pairs in ``due``."""
        answers = {
            "liveness_record": BACKEND_SOURCED_LIVENESS,
            "store_clock": clock,
            "sweep_candidates": lambda _thresholds: list(due),
            "sweep_pair": lambda _artifact, _agent, _thresholds: "reclaim_heartbeat",
        }
        for name, value in answers.items():
            self.monkeypatch.setattr(self.registry, name, value, raising=False)

    def ask(self, route: str, path: str = _PLAN, **body: object) -> dict:
        return post(resolve_endpoint(self.server.coordinator_root), route, {"session_id": str(uuid4()), "path": path, **body})

    def status(self, detail: str = "full") -> dict:
        operator = {"Coherence-Local-Operator": "true"}
        return get(resolve_endpoint(self.server.coordinator_root), f"/status?detail={detail}", extra_headers=operator)

    def record(self, path: str) -> UUID:
        """``path`` recorded with the committed bytes, and other bytes on disk."""
        assert self.ask("/hooks/pre-read", path, content_hash=sha256_hex(_RECORDED))["status"] == "fresh"
        (self.server.coordinator_root / path).write_bytes(_ON_DISK)
        return self.registry.lookup_artifact_id_by_name(path)

    def peer_writing(self, artifact: UUID, beat: int) -> UUID:
        """A session that acquired the file, has not committed, and last sent a
        heartbeat at ``beat``."""
        peer = uuid4()
        self.registry.set_agent_state(artifact, peer, MESIState.EXCLUSIVE, trigger="write", tick=beat)
        self.registry.record_heartbeat(peer, beat)
        return peer

    def reclaimed(self, path: str, at: int) -> str:
        """An agent whose only record is a grant the sweep took back at ``at``."""
        artifact = self.registry.resolve_or_register(path, "h")
        agent = self.peer_writing(artifact, at - 1_000)
        assert _sweep_stable_grants(self.server, _CFG, at) == 1
        return str(agent)


@pytest.fixture
def strict() -> bool:
    return False


@pytest.fixture
def desk(tmp_path: Path, strict: bool, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Desk]:
    """A coordinator over a git workspace with two committed files."""
    (tmp_path / "data").mkdir()
    for path in (_PLAN, _NOTES):
        (tmp_path / path).write_bytes(_RECORDED)
    identity = ("-c", "user.email=t@example.com", "-c", "user.name=t")
    for command in (("init", "-q"), ("add", "data"), (*identity, "commit", "-qm", "seed")):
        subprocess.run(["git", "-C", str(tmp_path), *command], check=True, capture_output=True)
    server = serve_in_process(tmp_path, "store-clock", strict=strict)
    try:
        yield _Desk(server, monkeypatch)
    finally:
        server.shutdown()


# --- /status ----------------------------------------------------------------------


@pytest.mark.parametrize("shift", _SHIFTS)
def test_the_operator_view_names_the_stores_time_and_ages_a_reclaim_by_it(desk: _Desk, shift: int) -> None:
    """A row listed only for its reclaim is shown for 24 hours from it, on the
    clock the reclaim was stamped with."""
    clock = _StoreTime(shift)
    at_the_edge = desk.reclaimed("edge.md", clock.now - _DAY)
    past_it = desk.reclaimed("past.md", clock.now - _DAY - 1)
    desk.keep_time_in_the_store(clock)

    body = desk.status()

    assert body["store_clock_unix_ts"] == clock.now and clock.reads == [clock.now]
    listed = {row["agent_id"] for row in body["sessions"]}
    assert at_the_edge in listed and past_it not in listed


def test_only_the_operator_view_of_a_store_that_keeps_the_time_names_it(desk: _Desk) -> None:
    """A SQLite body keeps its keys at every tier, and the tiers that list no
    stamp do not ask the store for its time."""
    for detail in ("minimal", "metrics", "full"):
        assert "store_clock_unix_ts" not in desk.status(detail), detail
    clock = _StoreTime(0)
    desk.keep_time_in_the_store(clock)
    for detail in ("minimal", "metrics"):
        assert "store_clock_unix_ts" not in desk.status(detail), detail
    assert clock.reads == []


@pytest.mark.parametrize("fault", _FAULTS)
def test_a_status_that_cannot_read_the_stores_time_answers_degraded(desk: _Desk, fault: Callable[[], int]) -> None:
    """Never with this host's time in its place."""
    desk.record(_PLAN)
    timeouts = desk.status("metrics")["watchdog_timeouts_total"]
    desk.keep_time_in_the_store(fault)

    body = desk.status()

    assert body["degraded"] is True and body["tracked_artifacts"] is None and body["sessions"] is None
    assert "store_clock_unix_ts" not in body
    assert body["watchdog_timeouts_total"] == timeouts


# --- the two hooks that ask whether a write is in flight ------------------------------


@pytest.mark.parametrize("shift", _SHIFTS)
@pytest.mark.parametrize(("age", "explained"), [(_ACTIVE, True), (_QUIET, False)], ids=["active", "quiet"])
def test_pre_edit_judges_a_peers_write_by_the_stores_time(desk: _Desk, shift: int, age: int, explained: bool) -> None:
    clock = _StoreTime(shift)
    desk.peer_writing(desk.record(_PLAN), clock.now - age)
    desk.keep_time_in_the_store(clock)

    answer = desk.ask("/hooks/pre-edit")

    assert answer["ok"] is True and answer.get("disk_differs", False) is not explained, answer
    assert clock.reads == [clock.now]


@pytest.mark.parametrize("strict", [True])
@pytest.mark.parametrize("shift", _SHIFTS)
@pytest.mark.parametrize(("age", "explained"), [(_ACTIVE, True), (_QUIET, False)], ids=["active", "quiet"])
def test_a_denied_read_judges_a_peers_write_by_the_stores_time(
    desk: _Desk, shift: int, age: int, explained: bool
) -> None:
    clock = _StoreTime(shift)
    desk.peer_writing(desk.record(_PLAN), clock.now - age)
    desk.keep_time_in_the_store(clock)

    answer = desk.ask("/hooks/pre-read", content_hash=sha256_hex(_ON_DISK))

    reason = answer["hookSpecificOutput"]["permissionDecisionReason"]
    assert ("another agent is writing" in reason) is explained, reason
    assert ("made outside the coordinator" in reason) is not explained, reason
    assert clock.reads == [clock.now]


@pytest.mark.parametrize("strict", [True, False], ids=["read", "edit"])
@pytest.mark.parametrize("fault", _FAULTS)
def test_a_hook_that_cannot_read_the_stores_time_gives_its_store_fault_answer(
    desk: _Desk, strict: bool, fault: Callable[[], int]
) -> None:
    """The answer it gives for any other store fault, with nothing granted and
    the peer's grant untouched."""
    artifact = desk.record(_PLAN)
    peer = desk.peer_writing(artifact, int(time.time()))
    before = desk.registry.get_state_map(artifact)
    desk.keep_time_in_the_store(fault)

    route, body = ("/hooks/pre-read", {"content_hash": sha256_hex(_ON_DISK)}) if strict else ("/hooks/pre-edit", {})
    answer = desk.ask(route, **body)

    assert answer["ok"] is False and answer["reason"].startswith("internal: "), answer
    assert desk.registry.get_state_map(artifact) == before and before[peer] is MESIState.EXCLUSIVE


# --- the foreign-write pass -----------------------------------------------------------


def _detect(desk: _Desk, now: int, tick_clock: dict[str, float]) -> int:
    return run_detection_pass(
        desk.server, now_unix=now, window_sec=10.0, poll_budget_sec=30.0, stat_cache={}, reported_faults=set(),
        tick_clock=tick_clock, max_gap_sec=1_000_000.0,
    )


@pytest.mark.parametrize("shift", _SHIFTS)
def test_the_detection_pass_judges_a_write_in_flight_by_the_stores_time(desk: _Desk, shift: int) -> None:
    """The time is read once for the pass, however many files it looks at."""
    clock, host_now = _StoreTime(shift), int(time.time()) + 600
    active, quiet = desk.record(_PLAN), desk.record(_NOTES)
    desk.peer_writing(active, clock.now - _ACTIVE)
    desk.peer_writing(quiet, clock.now - _QUIET)
    desk.keep_time_in_the_store(clock)
    tick_clock: dict[str, float] = {}

    assert _detect(desk, host_now, tick_clock) == 2

    assert desk.registry.foreign_write_totals() == {active: {"lag_suppressed": 1}, quiet: {"foreign": 1}}
    assert clock.reads == [clock.now] and tick_clock == {"last_tick_unix": host_now}


def test_the_detection_pass_still_ages_a_commit_by_the_loops_tick(desk: _Desk) -> None:
    """Only heartbeats are judged on the store's clock: a commit still landing
    excuses a mismatch by the loop's tick, as before."""
    artifact = desk.record(_PLAN)
    committed = desk.registry.commit_cas(artifact, uuid4(), expected_version=1, content_hash="h2")
    assert isinstance(committed, tuple), committed
    desk.keep_time_in_the_store(_StoreTime(2 * _DAY))

    assert _detect(desk, int(desk.registry.get_artifact_updated_at(artifact)) + 1, {}) == 1

    assert desk.registry.foreign_write_totals() == {artifact: {"lag_suppressed": 1}}


def test_the_detection_pass_uses_the_loops_tick_where_stamps_are_caller_ticks(desk: _Desk) -> None:
    host_now = int(time.time()) + 600
    active, quiet = desk.record(_PLAN), desk.record(_NOTES)
    desk.peer_writing(active, host_now - _ACTIVE)
    desk.peer_writing(quiet, host_now - _QUIET)

    assert _detect(desk, host_now, {}) == 2

    assert desk.registry.foreign_write_totals() == {active: {"lag_suppressed": 1}, quiet: {"foreign": 1}}


@pytest.mark.parametrize("fault", _FAULTS)
def test_a_detection_pass_that_cannot_read_the_stores_time_is_not_recorded(
    desk: _Desk, fault: Callable[[], int]
) -> None:
    """It observed nothing: no count, no tick, and it raises nothing."""
    desk.peer_writing(desk.record(_PLAN), int(time.time()))
    recorded: list[float] = []
    desk.monkeypatch.setattr(desk.registry, "record_detection_tick", lambda now, **_kwargs: recorded.append(now))
    desk.keep_time_in_the_store(fault)
    tick_clock: dict[str, float] = {}

    assert _detect(desk, int(time.time()), tick_clock) == 0

    assert desk.registry.foreign_write_totals() == {} and recorded == [] and tick_clock == {}


# --- the sweep's log line ---------------------------------------------------------------


def _two_pairs(desk: _Desk) -> tuple[tuple[UUID, UUID], ...]:
    return tuple((desk.registry.resolve_or_register(path, "h"), uuid4()) for path in (_PLAN, _NOTES))


def _reclaim_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if "sweep reclaimed grant" in record.getMessage()]


def test_the_sweeps_log_line_carries_the_stores_time(desk: _Desk, caplog: pytest.LogCaptureFixture) -> None:
    clock = _StoreTime(2 * _DAY)
    desk.keep_time_in_the_store(clock, due=_two_pairs(desk))
    with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
        assert _sweep_stable_grants(desk.server, _CFG, 7) == 2
    assert [f"tick={clock.now} " in line for line in _reclaim_lines(caplog)] == [True, True]
    assert clock.reads == [clock.now]


def test_the_sweeps_log_line_carries_the_loops_tick_where_stamps_are_caller_ticks(
    desk: _Desk, caplog: pytest.LogCaptureFixture
) -> None:
    now = int(time.time())
    with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
        desk.reclaimed("held.md", now)
    [line] = _reclaim_lines(caplog)
    assert f"tick={now} " in line


@pytest.mark.parametrize("fault", _FAULTS)
def test_a_sweep_that_cannot_read_the_stores_time_still_reports_every_reclaim(
    desk: _Desk, fault: Callable[[], int], caplog: pytest.LogCaptureFixture
) -> None:
    """The line then names no time, rather than this host's."""
    desk.keep_time_in_the_store(fault, due=_two_pairs(desk))
    with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
        assert _sweep_stable_grants(desk.server, _CFG, 7) == 2
    lines = _reclaim_lines(caplog)
    assert len(lines) == 2 and not any("tick" in line for line in lines), lines
    assert desk.status("metrics")["sweep_reclaims_total"] == 2


def test_a_failed_time_read_does_not_hide_the_sweeps_own_error(desk: _Desk) -> None:
    desk.keep_time_in_the_store(_unreachable)

    def closed(_thresholds: object) -> list:
        raise PostgresBindingError("the registry is closed")

    desk.monkeypatch.setattr(desk.registry, "sweep_candidates", closed)
    with pytest.raises(PostgresBindingError):
        _sweep_stable_grants(desk.server, _CFG, 7)
