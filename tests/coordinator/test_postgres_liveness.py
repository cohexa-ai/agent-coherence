# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The sweep on a Postgres store: which pairs it judges due, by whose clock,
and that a reclaim lands whole or not at all.

The tests at the top read the rendered script and need no driver. Each test
that needs a live Postgres carries its own ``real_substrate`` mark and skips
unless ``CCS_TEST_PG_DSN`` names an owner DSN and the ``coherent-row`` extra
(psycopg) is installed. The live tests provision their own ``ccs_live_it``
schema and drop it afterwards, so run them one at a time (``-n 0``).

A live test makes a pair old by writing its stamps back in time through the
owner connection, never by waiting, except where the wait is what it checks.
"""

from __future__ import annotations

import logging
import math
import os
import re
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import NamedTuple
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres import _liveness, provisioning
from ccs.coordinator.postgres._arbitration import _TransitionFlags
from ccs.coordinator.postgres._vocab import _STORE_CLOCK_SQL, _sweep_trigger_rows
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry, PostgresBindingError, PostgresRegistryConfig
from ccs.coordinator.registry_protocol import (
    FORGOTTEN_TRIGGER,
    RECLAIM_TRIGGERS,
    SWEEP_NO_GRANT_TIME,
    LivenessThresholds,
)
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import CasRetryable, CommitNotAllowed, ForgetRefused
from ccs.core.states import MESIState, TransientState
from ccs.core.substrate import sha256_hex
from ccs.core.types import CommitAllEntry, ConflictDetail
from tests.conformance import pg_spike_sql
from tests.coordinator._pg_app_role import app_role_store, owner_dsn
from tests.coordinator.test_postgres_provisioning import _function_ddl, _kept_script
from tests.coordinator.test_postgres_registry import _backend_pid, _wait_or_return
from tests.pid_lock_helpers import write_coordinator_pid_file
from tests.test_registry_selection import _folds_no_names, _hold_the_workspace_lock, _select_store

_SCHEMA = "ccs_live_it"
_TENANT = "tenant_one"
_OTHER_TENANT = "tenant_two"
_CLOCK = "floor(extract(epoch FROM clock_timestamp()))::bigint"
# Far enough above and below every threshold that no slow run crosses one.
_OLD = 10_000
_THRESHOLDS = LivenessThresholds(transient_timeout=600, heartbeat_timeout=600, max_hold=3_600)


# --- the rendered script -----------------------------------------------------------


def _function(name: str) -> str:
    """One function's statement from the script a fresh store gets."""
    return _function_ddl(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE), name)


def test_the_store_holds_what_each_sweep_trigger_means_as_the_binding_decides_it() -> None:
    """The one copy of the trigger sets the store keeps, beside the flags the
    binding sends with every other transition."""
    rows = re.findall(r"\('(\w+)', (\w+), (\w+), (\w+)\)", _sweep_trigger_rows(0))
    assert {trigger for trigger, *_ in rows} == RECLAIM_TRIGGERS | {FORGOTTEN_TRIGGER}
    for trigger, *stored in rows:
        flags = _TransitionFlags.for_trigger(trigger)
        assert [value == "true" for value in stored] == [flags.bumps_epoch, flags.reclaims, flags.captures_claim], trigger
        assert flags.promotes_commit is False, trigger
    assert _sweep_trigger_rows(12) in _function("sweep_pair")


def test_one_definer_function_judges_and_moves_a_pair() -> None:
    """The wait for the anchor comes before the pair is read, both functions
    judge with one expression, and neither relaxes the store's commit."""
    pair, candidates = _function("sweep_pair"), _function("sweep_candidates")
    assert pair.index("UPDATE anchor ") < pair.index("INTO v_verdict") < pair.index("PERFORM set_agent_state(")
    judged = re.search(r"SELECT (CASE WHEN .*?)\s+INTO v_verdict", pair, re.DOTALL).group(1)
    listed = re.search(r"AND (CASE WHEN .*?) IS NOT NULL\n\s+ORDER BY", candidates, re.DOTALL).group(1)
    assert " ".join(judged.split()) == " ".join(listed.split())
    for ddl in (pair, candidates):
        assert "SECURITY DEFINER" in ddl and f"SET search_path = {_SCHEMA}, pg_temp" in ddl
        assert "synchronous_commit" not in ddl and "clock_timestamp" not in ddl


_COMMIT_FUNCTIONS = ("decide_commit_cas", "commit_cas", "commit_cas_if_basis", "commit_all", "set_artifact_and_content")
_STAMPED = re.compile(r"\b\w+ = now\(\)")
_CLOCK_USE = re.compile(r"\bnow\(\)|clock_timestamp|current_timestamp|statement_timestamp|\b\w*_tick\b|\bheartbeats\b")


def _clock_uses(ddl: str) -> list[str]:
    """Every use of a clock, a tick or a heartbeat in a function's code, the
    stamps it only writes left out."""
    code = re.sub(r"--[^\n]*", "", ddl)
    written = re.sub(r"\b(granted_at_tick|last_reclaim_tick) = ", "", _STAMPED.sub("", code))
    return _CLOCK_USE.findall(written)


@pytest.mark.parametrize("name", _COMMIT_FUNCTIONS)
def test_no_commit_decision_reads_a_clock_or_a_stamp(name: str) -> None:
    """A holder past every threshold commits until a sweep has moved its pair:
    the fence refuses it, never a deadline."""
    kept = {"granted_at_tick", "last_reclaim_tick"}
    assert set(_clock_uses(_function(name))) <= kept, name


def test_the_scan_sees_a_deadline_in_a_commit_decision() -> None:
    ddl = _function("decide_commit_cas")
    late = ddl.replace("BEGIN\n", "BEGIN\n    IF now() > p_deadline THEN RETURN; END IF;\n", 1)
    stale = ddl.replace("BEGIN\n", "BEGIN\n    PERFORM 1 FROM heartbeats WHERE last_tick < 5;\n", 1)
    assert _clock_uses(late) and {"heartbeats", "last_tick"} <= set(_clock_uses(stale))


# The four functions that stamp a time, and how often each names the tick it is
# sent: once as a parameter, and once more where a missing one is refused.
_STAMPING_FUNCTIONS = {
    "record_heartbeat": 2, "record_last_reclamation": 1, "set_agent_state": 1, "set_agent_transient": 1,
}


@pytest.mark.parametrize("name", sorted(_STAMPING_FUNCTIONS))
def test_a_stamp_is_the_stores_clock_and_never_the_tick_sent(name: str) -> None:
    """The clock is read only once the anchor is held, so a call that waited
    is stamped when it went on. A heartbeat takes no anchor: it stamps where
    it replaces the agent's row, which it does once it holds that row."""
    code = re.sub(r"--[^\n]*", "", _function(name))
    assert code.count("p_tick") == _STAMPING_FUNCTIONS[name]
    assert "greatest" not in code and "excluded.last_tick" not in code
    lock = "ON CONFLICT (tenant_id, agent) DO UPDATE" if name == "record_heartbeat" else "UPDATE anchor "
    assert code.rindex(lock) < code.rindex(_STORE_CLOCK_SQL)


# --- the binding's own checks --------------------------------------------------------


_STAMPING_WRITERS: dict[str, Callable[[PostgresArtifactRegistry, UUID, UUID, int], object]] = {
    "grant": lambda reg, artifact, agent, tick: reg.set_agent_state(
        artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=tick
    ),
    "transient": lambda reg, artifact, agent, tick: reg.set_agent_transient(
        artifact, agent, TransientState.IED, entered_tick=tick
    ),
    "reclamation": lambda reg, artifact, agent, tick: reg.record_last_reclamation(
        agent, artifact, "reclaim_heartbeat", tick
    ),
    "heartbeat": lambda reg, _artifact, agent, tick: reg.record_heartbeat(agent, tick),
}


@pytest.mark.parametrize("writer", sorted(_STAMPING_WRITERS))
def test_the_binding_still_refuses_a_missing_tick(writer: str, monkeypatch) -> None:
    """The store ignores the tick, so a caller that lost its clock would
    otherwise pass here and fail only on the registries that keep it."""
    registry = object.__new__(PostgresArtifactRegistry)
    monkeypatch.setattr(registry, "_mutate", lambda *_call: pytest.fail("the call was sent"))
    with pytest.raises(ValueError, match="tick"):
        _STAMPING_WRITERS[writer](registry, uuid4(), uuid4(), None)


@pytest.mark.parametrize("field", ["transient_timeout", "heartbeat_timeout", "max_hold"])
@pytest.mark.parametrize("value", [None, math.nan, math.inf, -math.inf, 0, 0.5, True, "60"])
def test_the_binding_names_the_threshold_it_refuses(field: str, value: object) -> None:
    with pytest.raises(ValueError, match=f"{field} must be a finite number of at least 1 second"):
        _liveness._seconds(replace(_THRESHOLDS, **{field: value}))


def test_the_thresholds_go_to_the_store_in_its_own_order() -> None:
    assert _liveness._seconds(LivenessThresholds(1, 2.5, 3)) == (1, 2.5, 3)
    order = [re.search(rf"\bp_{name}_sec\b", _function("sweep_pair")).start() for name in ("transient", "heartbeat", "max_hold")]
    assert order == sorted(order)


def test_an_answer_the_binding_does_not_know_is_an_error_not_a_reclaim(monkeypatch) -> None:
    registry = object.__new__(PostgresArtifactRegistry)
    for answer in (*RECLAIM_TRIGGERS, FORGOTTEN_TRIGGER, SWEEP_NO_GRANT_TIME, None):
        monkeypatch.setattr(registry, "_mutate", lambda *_call, answer=answer: [(answer,)])
        assert registry.sweep_pair(uuid4(), uuid4(), _THRESHOLDS) == answer
    monkeypatch.setattr(registry, "_mutate", lambda *_call: [("kept",)])
    with pytest.raises(PostgresBindingError):
        registry.sweep_pair(uuid4(), uuid4(), _THRESHOLDS)


# --- live --------------------------------------------------------------------------


@dataclass(frozen=True)
class _Store:
    dsn: str

    def owner(self, *, autocommit: bool = True):
        import psycopg  # noqa: PLC0415 - the live half needs the extra

        return psycopg.connect(self.dsn, autocommit=autocommit)

    def registry(self, tenant: str = _TENANT, **extra: object) -> PostgresArtifactRegistry:
        return PostgresArtifactRegistry(PostgresRegistryConfig(dsn=self.dsn, schema=_SCHEMA, tenant=tenant, **extra))


@pytest.fixture
def store() -> Iterator[_Store]:
    """A freshly provisioned ``ccs_live_it`` schema, dropped afterwards."""
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CCS_TEST_PG_DSN (owner DSN) to run the Postgres sweep tests")
    psycopg = pytest.importorskip("psycopg", reason="the live sweep tests need the coherent-row extra")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")
        conn.execute(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE))
    try:
        yield _Store(dsn)
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


@dataclass(frozen=True)
class _Row:
    """A pair to seed. Each age is in seconds before the store's clock now;
    ``None`` leaves that stamp out."""

    state: str = "EXCLUSIVE"
    beat_age: int | None = 0
    grant_age: int | None = 0
    transient_age: int | None = None
    tenant: str = _TENANT


def _seed(conn, row: _Row = _Row(), schema: str = _SCHEMA) -> tuple[UUID, UUID]:
    """One artifact at version 1 and generation 0, and one agent's row on it."""
    artifact, agent = uuid4(), uuid4()
    held = row.state in ("EXCLUSIVE", "MODIFIED")
    transient = None if row.transient_age is None else "MWB"
    conn.execute(
        f"INSERT INTO {schema}.artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash) "
        "VALUES (%s, %s, %s, 1, 0, 'h0')",
        (row.tenant, artifact.hex, f"{artifact.hex}.md"),
    )
    conn.execute(f"INSERT INTO {schema}.anchor (tenant_id, artifact_id) VALUES (%s, %s)", (row.tenant, artifact.hex))
    conn.execute(
        f"INSERT INTO {schema}.agent_states (tenant_id, artifact_id, agent, state, read_generation, granted_at_tick, "
        f"transient_state, transient_tick) VALUES (%s, %s, %s, %s, 0, {_CLOCK} - %s::bigint, %s, {_CLOCK} - %s::bigint)",
        (row.tenant, artifact.hex, agent.hex, row.state, row.grant_age if held else None, transient, row.transient_age),
    )
    if row.beat_age is not None:
        conn.execute(
            f"INSERT INTO {schema}.heartbeats (tenant_id, agent, last_tick) VALUES (%s, %s, {_CLOCK} - %s::bigint)",
            (row.tenant, agent.hex, row.beat_age),
        )
    return artifact, agent


class _Pair(NamedTuple):
    state: str
    generation: int
    reclaimed_by: str | None
    reclaimed_at: int | None
    transient: str | None
    granted_at: int | None


def _pair(conn, artifact: UUID, agent: UUID, tenant: str = _TENANT) -> _Pair:
    row = conn.execute(
        f"SELECT s.state, a.owner_generation, s.last_reclaim_trigger, s.last_reclaim_tick, s.transient_state, "
        f"s.granted_at_tick FROM {_SCHEMA}.artifacts a JOIN {_SCHEMA}.agent_states s USING (tenant_id, artifact_id) "
        "WHERE tenant_id = %s AND artifact_id = %s AND s.agent = %s",
        (tenant, artifact.hex, agent.hex),
    ).fetchone()
    return _Pair(*row)


def _clock(conn) -> int:
    return conn.execute(f"SELECT {_CLOCK}").fetchone()[0]


def _rows(conn) -> dict[str, list[tuple]]:
    """Every row of every table a sweep could reach."""
    tables = ("artifacts", "anchor", "agent_states", "heartbeats", "forgotten_agents", "pending_notices")
    return {table: sorted(conn.execute(f"SELECT * FROM {_SCHEMA}.{table}").fetchall(), key=repr) for table in tables}


@pytest.mark.real_substrate
@pytest.mark.parametrize("state", ["EXCLUSIVE", "MODIFIED"])
@pytest.mark.parametrize(
    ("ages", "trigger"),
    [
        ({"beat_age": None}, "reclaim_heartbeat"),
        ({"beat_age": _OLD}, "reclaim_heartbeat"),
        ({"beat_age": 0, "grant_age": _OLD}, "reclaim_max_hold"),
        ({"beat_age": _OLD, "grant_age": _OLD}, "reclaim_heartbeat"),
        ({"beat_age": _OLD, "grant_age": None}, "reclaim_heartbeat"),
    ],
    ids=["never-beat", "beat-stale", "held-too-long", "both-the-heartbeat-first", "stale-with-no-grant-time"],
)
def test_a_due_write_grant_is_reclaimed_once(store, state: str, ages: dict, trigger: str) -> None:
    """The pair is listed, moves to INVALID with the generation one higher and
    the reclaim recorded at the store's clock, and a second sweep finds
    nothing left to do."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state=state, **ages))
        assert reg.sweep_candidates(_THRESHOLDS) == [(artifact, agent)]
        before = _clock(conn)
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) == trigger
        after = _clock(conn)

        swept = _pair(conn, artifact, agent)
        assert swept == _Pair("INVALID", 1, trigger, swept.reclaimed_at, None, None)
        assert before <= swept.reclaimed_at <= after
        assert reg.get_last_reclamation(agent, artifact) == (trigger, swept.reclaimed_at)

        assert reg.sweep_candidates(_THRESHOLDS) == []
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) is None
        assert _pair(conn, artifact, agent) == swept


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    "row",
    [
        _Row(),
        _Row(state="MODIFIED"),
        _Row(state="SHARED", beat_age=None),
        _Row(state="INVALID", beat_age=None),
        _Row(beat_age=None, grant_age=_OLD, transient_age=0),
    ],
    ids=["exclusive-and-beating", "modified-and-beating", "a-reader", "an-invalid-copy", "stale-but-mid-transition"],
)
def test_a_pair_that_is_not_due_is_neither_listed_nor_moved(store, row: _Row) -> None:
    """A read grant has no heartbeat to answer for. A pair in a transient
    state is judged by that alone, so neither a stale heartbeat nor a long
    hold ends it while a transition is in flight."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, row)
        before = _pair(conn, artifact, agent)
        assert reg.sweep_candidates(_THRESHOLDS) == []
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) is None
        assert _pair(conn, artifact, agent) == before


@pytest.mark.real_substrate
@pytest.mark.parametrize(("state", "generation"), [("EXCLUSIVE", 1), ("MODIFIED", 1), ("SHARED", 0), ("INVALID", 0)])
def test_an_expired_transient_is_ended_without_a_reclaim_record(store, state: str, generation: int) -> None:
    """The pair moves to INVALID and its transient is cleared. Only a write
    grant moves the generation, and no reclaim is recorded for any."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state=state, transient_age=_OLD))
        assert reg.sweep_candidates(_THRESHOLDS) == [(artifact, agent)]
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) == "timeout"
        assert _pair(conn, artifact, agent) == _Pair("INVALID", generation, None, None, None, None)
        assert reg.get_transient_tick(artifact, agent) is None
        assert reg.sweep_candidates(_THRESHOLDS) == []


@pytest.mark.real_substrate
def test_a_write_grant_with_no_grant_time_is_reported_not_reclaimed(store, caplog) -> None:
    """Its heartbeat is fresh and its age is unknown, so it is left as it is,
    said so, and not counted, on every sweep."""
    service = CoordinatorService(store.registry())
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(grant_age=None))
        before = _pair(conn, artifact, agent)
        assert service.registry.sweep_pair(artifact, agent, _THRESHOLDS) == SWEEP_NO_GRANT_TIME
        with caplog.at_level(logging.WARNING, logger="ccs.coordinator.service"):
            assert service.enforce_liveness(current_tick=0, thresholds=_THRESHOLDS) == 0
        assert [record.getMessage() for record in caplog.records] == [
            f"sweep: M/E holder has no granted_at slot; skipping max-hold check agent={agent} artifact={artifact}"
        ]
        assert _pair(conn, artifact, agent) == before


# A threshold's field, a row whose stamps are all fresh, and the stamp the
# threshold is compared with.
_EDGES: dict[str, tuple[_Row, str, str]] = {
    "transient_timeout": (_Row(transient_age=0), "agent_states", "transient_tick"),
    "heartbeat_timeout": (_Row(), "heartbeats", "last_tick"),
    "max_hold": (_Row(), "agent_states", "granted_at_tick"),
}
_LATE_IN_A_SECOND = "SELECT pg_sleep(mod(1.55 - mod(extract(epoch FROM clock_timestamp()), 1), 1)::float8)"


@pytest.mark.real_substrate
@pytest.mark.parametrize("field", _EDGES)
def test_a_pair_falls_due_at_its_threshold_and_not_a_second_before(store, field: str) -> None:
    """Judged by the store's clock, read before and after: a run in which it
    moved on in between cannot tell the two apart, so it is made again. Each
    run starts late in a second, where a clock rounded to the nearest second
    instead of down would call the younger pair due, so only the calls that
    judge are made from there."""
    reg = store.registry()
    row, table, stamp = _EDGES[field]
    thresholds = replace(_THRESHOLDS, **{field: 100})
    age = f"UPDATE {_SCHEMA}.{table} SET {stamp} = {_CLOCK} - CASE agent WHEN %s THEN 100 ELSE 99 END WHERE agent IN (%s, %s)"
    with store.owner() as conn:
        for _attempt in range(20):
            due, early = _seed(conn, row), _seed(conn, row)
            conn.execute(_LATE_IN_A_SECOND)
            before = _clock(conn)
            conn.execute(age, (due[1].hex, due[1].hex, early[1].hex))
            listed = reg.sweep_candidates(thresholds)
            answers = [reg.sweep_pair(*pair, thresholds) for pair in (early, due)]
            if _clock(conn) == before:
                break
        else:
            pytest.fail("cannot tell: the store's clock moved on during every attempt")
        assert due in listed and early not in listed
        assert answers[0] is None and answers[1] in RECLAIM_TRIGGERS


@pytest.mark.real_substrate
def test_the_pairs_are_listed_in_binary_order_and_only_for_the_bound_tenant(store) -> None:
    reg = store.registry()
    with store.owner() as conn:
        due = [_seed(conn, _Row(beat_age=None)) for _ in range(6)]
        other = _seed(conn, _Row(beat_age=None, tenant=_OTHER_TENANT))
        assert reg.sweep_candidates(_THRESHOLDS) == sorted(due, key=lambda pair: (pair[0].hex, pair[1].hex))
        assert reg.sweep_pair(*other, _THRESHOLDS) is None
        assert _pair(conn, *other, tenant=_OTHER_TENANT).state == "EXCLUSIVE"


@pytest.mark.real_substrate
def test_an_artifact_removed_after_it_was_listed_does_not_stop_the_sweep(store, monkeypatch) -> None:
    """The removal lands between the list and the pair's own call. That pair
    answers nothing and the next is still reclaimed."""
    reg = store.registry()
    with store.owner() as conn:
        pairs = sorted((_seed(conn, _Row(beat_age=None)) for _ in range(2)), key=lambda pair: pair[0].hex)
        listed = reg.sweep_candidates(_THRESHOLDS)
        assert listed == pairs
        store.registry().remove_artifact(pairs[0][0])
        monkeypatch.setattr(reg, "sweep_candidates", lambda _thresholds: listed)
        assert CoordinatorService(reg).enforce_liveness(current_tick=0, thresholds=_THRESHOLDS) == 1
        assert _pair(conn, *pairs[1]).state == "INVALID"


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    "bad",
    ["NULL", "'NaN'", "0", "0.5", "'Infinity'", "'-Infinity'", "-1"],
    ids=["null", "nan", "zero", "below-one", "infinite", "minus-infinite", "negative"],
)
def test_the_store_refuses_an_unusable_threshold_before_it_writes(store, bad: str) -> None:
    """Refused in the store too, since any holder of the coordinator role can
    call the functions: a threshold that compares with nothing would reclaim
    every grant or none."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(beat_age=None))
        before = _rows(conn)
        for position in range(3):
            thresholds = ", ".join(bad if n == position else "600" for n in range(3))
            for call in (
                f"SELECT * FROM {_SCHEMA}.sweep_candidates('{_TENANT}', {thresholds})",
                f"SELECT {_SCHEMA}.sweep_pair('{_TENANT}', '{artifact.hex}', '{agent.hex}', {thresholds})",
            ):
                with pytest.raises(psycopg.Error) as refused:
                    conn.execute(call)
                assert refused.value.sqlstate == provisioning.NULL_COMPARAND_SQLSTATE, call
        assert _rows(conn) == before


@pytest.mark.real_substrate
def test_the_stores_clock_reads_whole_seconds_rounded_down(store) -> None:
    reg = store.registry()
    with store.owner() as conn:
        for _ in range(40):
            before, now, after = _clock(conn), reg.store_clock(), _clock(conn)
            assert isinstance(now, int) and before <= now <= after
            time.sleep(0.05)


@pytest.mark.real_substrate
def test_the_coordinator_role_sweeps_with_no_privilege_but_the_calls() -> None:
    dsn = owner_dsn()
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with app_role_store(dsn) as role, psycopg.connect(dsn, autocommit=True) as conn:
        config = PostgresRegistryConfig(dsn=role.url(), schema=role.schema, tenant=_TENANT, require_app_role=True)
        reg = PostgresArtifactRegistry(config)
        pair = _seed(conn, _Row(beat_age=None), schema=role.schema)
        assert reg.sweep_candidates(_THRESHOLDS) == [pair]
        assert reg.sweep_pair(*pair, _THRESHOLDS) == "reclaim_heartbeat"
        assert abs(reg.store_clock() - _clock(conn)) <= 1
        reg.close()


# --- live: what lands while a sweep waits --------------------------------------------


class _Asked(threading.Thread):
    """One call on another connection, running while the test does something
    else; :meth:`answer` returns what it returned or raised."""

    def __init__(self, call: Callable[[], object]) -> None:
        super().__init__(daemon=True)
        self._call, self._answer = call, None
        self.start()

    def run(self) -> None:
        try:
            self._answer = self._call()
        except Exception as exc:  # noqa: BLE001 - handed to the test, never swallowed
            self._answer = exc

    def answer(self) -> object:
        self.join(timeout=30)
        assert not self.is_alive(), "the waiting call never finished"
        return self._answer


def _require_wait(store: _Store, pid: int, asked: _Asked) -> None:
    """Three verdicts: it waited (go on), it returned while the lock was held
    (refuted), or neither was seen in time, which cannot tell and fails."""
    seen = _wait_or_return(store.dsn, pid, asked, time.monotonic() + 10)
    if seen == "neither":
        pytest.fail("cannot tell: the call was never seen waiting on a lock")
    assert seen == "waited", f"refuted: the call returned {asked.answer()!r} while the lock was held"


@contextmanager
def _holding(store: _Store, statement: str, params: tuple[object, ...]) -> Iterator:
    """An owner transaction that ran ``statement`` and holds what it locked
    until the body commits it."""
    conn = store.owner(autocommit=False)
    try:
        conn.execute(statement, params)
        yield conn
    finally:
        conn.rollback()
        conn.close()


_LOCK_ANCHOR = f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE"
_LOCK_PAIR = f"SELECT 1 FROM {_SCHEMA}.agent_states WHERE tenant_id = %s AND artifact_id = %s AND agent = %s FOR UPDATE"


def _patient(store: _Store) -> PostgresArtifactRegistry:
    return store.registry(lock_timeout_ms=30_000, statement_timeout_ms=30_000)


@pytest.mark.real_substrate
def test_a_heartbeat_that_lands_while_the_sweep_waits_keeps_the_holder(store) -> None:
    """The holder's heartbeat is stale when the sweep asks, and a new one
    lands while the sweep waits for the artifact. The wait goes on for longer
    than the threshold after it, so a sweep that read the clock once the wait
    was over would find the new heartbeat stale too. Neither the state nor
    the generation moves."""
    thresholds = replace(_THRESHOLDS, heartbeat_timeout=1)
    sweeper, holder = _patient(store), store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(beat_age=30))
        granted_at = _pair(conn, artifact, agent).granted_at
        with _holding(store, _LOCK_ANCHOR, (_TENANT, artifact.hex)) as blocker:
            asked = _Asked(lambda: sweeper.sweep_pair(artifact, agent, thresholds))
            _require_wait(store, _backend_pid(sweeper), asked)
            beat_at = holder.store_clock()
            holder.record_heartbeat(agent, beat_at)
            time.sleep(2.1)
            assert _clock(conn) - beat_at >= 2, "cannot tell: the wait was no longer than the threshold"
            blocker.commit()
        assert asked.answer() is None
        assert _pair(conn, artifact, agent) == _Pair("EXCLUSIVE", 0, None, None, None, granted_at)


@pytest.mark.real_substrate
def test_a_grant_renewed_while_the_sweep_waits_is_kept(store) -> None:
    """The grant is past its longest hold when the sweep asks, and is taken
    afresh in the transaction the sweep waits for: the pair is judged as that
    transaction left it."""
    sweeper = _patient(store)
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(grant_age=_OLD))
        assert sweeper.sweep_candidates(_THRESHOLDS) == [(artifact, agent)]
        with _holding(store, _LOCK_ANCHOR, (_TENANT, artifact.hex)) as blocker:
            asked = _Asked(lambda: sweeper.sweep_pair(artifact, agent, _THRESHOLDS))
            _require_wait(store, _backend_pid(sweeper), asked)
            blocker.execute(
                f"UPDATE {_SCHEMA}.agent_states SET granted_at_tick = {_CLOCK} WHERE artifact_id = %s", (artifact.hex,)
            )
            blocker.commit()
        assert asked.answer() is None
        assert _pair(conn, artifact, agent)[:3] == ("EXCLUSIVE", 0, None)


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    ("function", "generation", "second_answer"),
    [("sweep_pair", 1, None), (pg_spike_sql.OUT_OF_ANCHOR_SWEEP_FN, 2, "reclaim_heartbeat")],
    ids=["the-stores-sweep", "judged-before-the-wait"],
)
def test_two_unelected_sweepers_bump_the_generation_once(store, function, generation, second_answer) -> None:
    """Two sweepers reach one pair together, with nothing electing one: the
    second waits for the first's transaction and finds the pair done. The
    same function judging before it waits moves the generation twice, so the
    overlap is real."""
    call = f"SELECT {_SCHEMA}.{function}(%s, %s, %s, 600, 600, 3600)"
    with store.owner() as conn, store.owner(autocommit=False) as first, store.owner() as second:
        conn.execute(pg_spike_sql.build_out_of_anchor_sweep_ddl(_SCHEMA))
        artifact, agent = _seed(conn, _Row(beat_age=None))
        pair = (_TENANT, artifact.hex, agent.hex)
        assert first.execute(call, pair).fetchone() == ("reclaim_heartbeat",)
        asked = _Asked(lambda: second.execute(call, pair).fetchone())
        _require_wait(store, second.info.backend_pid, asked)
        first.commit()
        assert asked.answer() == (second_answer,)
        swept = _pair(conn, artifact, agent)
        assert (swept.state, swept.generation) == ("INVALID", generation)


# --- live: a reclaim lands whole -------------------------------------------------------


def _swept_whole(conn, pair: tuple[str, str, str]) -> None:
    conn.execute(f"SELECT {_SCHEMA}.sweep_pair(%s, %s, %s, 600, 600, 3600)", pair)


def _swept_in_two(conn, pair: tuple[str, str, str]) -> None:
    """The reclaim as two calls, each a transaction of its own: what a sweep
    decided outside the store would do."""
    conn.execute(
        f"UPDATE {_SCHEMA}.artifacts SET owner_generation = owner_generation + 1 WHERE tenant_id = %s AND artifact_id = %s",
        pair[:2],
    )
    conn.execute(
        f"SELECT {_SCHEMA}.set_agent_state(%s, %s, %s, 'INVALID', 'reclaim_heartbeat', {_CLOCK}, false, true)", pair
    )


@pytest.mark.real_substrate
@pytest.mark.parametrize("ending", ["released", "cancelled"])
@pytest.mark.parametrize(("sweep", "whole"), [(_swept_whole, True), (_swept_in_two, False)], ids=["one-call", "two-calls"])
def test_bump_and_transition_are_one_transaction(store, sweep, whole: bool, ending: str) -> None:
    """The sweeper is parked on the pair's row, after it moved the generation.
    Another connection still reads the old generation, and a cancel there
    leaves neither change; released, both land. The same reclaim made in two
    calls shows its bump at once and keeps it when cancelled."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with store.owner() as conn, store.owner() as sweeper:
        artifact, agent = _seed(conn, _Row(beat_age=None))
        pair = (_TENANT, artifact.hex, agent.hex)
        with _holding(store, _LOCK_PAIR, pair) as blocker:
            asked = _Asked(lambda: sweep(sweeper, pair))
            _require_wait(store, sweeper.info.backend_pid, asked)
            parked = _pair(conn, artifact, agent)
            assert parked.state == "EXCLUSIVE"
            assert parked.generation == (0 if whole else 1)
            if ending == "cancelled":
                conn.execute("SELECT pg_cancel_backend(%s)", (sweeper.info.backend_pid,))
                assert isinstance(asked.answer(), psycopg.errors.QueryCanceled)
            blocker.rollback()
        after = (asked.answer(), _pair(conn, artifact, agent))
        if ending == "released":
            assert after[0] is None and after[1][:3] == ("INVALID", 1, "reclaim_heartbeat")
        else:
            assert after[1][:3] == ("EXCLUSIVE", 0 if whole else 1, None)


@pytest.mark.real_substrate
def test_a_sweep_that_times_out_waiting_changed_nothing_and_may_be_asked_again(store) -> None:
    sweeper = store.registry(lock_timeout_ms=200)
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(beat_age=None))
        with _holding(store, _LOCK_ANCHOR, (_TENANT, artifact.hex)):
            with pytest.raises(CasRetryable):
                sweeper.sweep_pair(artifact, agent, _THRESHOLDS)
        assert _pair(conn, artifact, agent)[:3] == ("EXCLUSIVE", 0, None)
        assert sweeper.sweep_pair(artifact, agent, _THRESHOLDS) == "reclaim_heartbeat"


# --- live: a deadline never refuses a commit --------------------------------------------


@pytest.mark.real_substrate
def test_holder_past_deadline_commits_until_reclaim_applies(store) -> None:
    """Both holders are past every threshold. The one not swept yet commits;
    the one swept is refused by its stale claim, the version unmoved, and
    through the service by name."""
    reg = store.registry()
    with store.owner() as conn:
        aged = _Row(beat_age=_OLD, grant_age=_OLD)
        unswept, swept = _seed(conn, aged), _seed(conn, aged)
        won, _ = reg.commit_cas(*unswept, expected_version=1, content_hash="late")
        assert won.version == 2

        assert reg.sweep_pair(*swept, _THRESHOLDS) == "reclaim_heartbeat"
        refused = reg.commit_cas(*swept, expected_version=1, content_hash="late")
        assert isinstance(refused, ConflictDetail)
        assert (refused.reason, refused.current_version) == ("stale_read_generation", 1)
        with pytest.raises(CommitNotAllowed):
            CoordinatorService(reg).commit(agent_id=swept[1], artifact_id=swept[0], content="late")
        assert reg.get_artifact(swept[0]).version == 1


def _commit_cas(reg, artifact: UUID, agent: UUID) -> int:
    return reg.commit_cas(artifact, agent, expected_version=1, content_hash="late")[0].version


def _commit_if_basis(reg, artifact: UUID, agent: UUID) -> int:
    return reg.commit_cas_if_basis({artifact: 1}, artifact, agent, expected_version=1, content_hash="late")[0].version


def _commit_all(reg, artifact: UUID, agent: UUID) -> int:
    reg.commit_all(agent, {artifact: CommitAllEntry(expected_version=1, content_hash="late")})
    return reg.get_artifact(artifact).version


def _service_commit(reg, artifact: UUID, agent: UUID) -> int:
    return CoordinatorService(reg).commit(agent_id=agent, artifact_id=artifact, content="late")[0].version


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    "commit",
    [_commit_cas, _commit_if_basis, _commit_all, _service_commit],
    ids=["at-a-version", "on-a-basis", "in-a-batch", "through-the-service"],
)
def test_no_deadline_vs_clock_denial(store, commit) -> None:
    """A write grant past every threshold still commits, each way it can."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(beat_age=_OLD, grant_age=_OLD))
        assert reg.sweep_candidates(_THRESHOLDS) == [(artifact, agent)], "the grant is due, or this shows nothing"
        assert commit(reg, artifact, agent) == 2


@pytest.mark.real_substrate
def test_a_session_past_its_lease_commits_until_it_is_reaped(store) -> None:
    """The same for a snapshot session: its lease is long stale, and its
    commit is decided by the version it pinned, until a pass reaps it."""
    service = CoordinatorService(store.registry())
    owner = uuid4()
    with store.owner() as conn:
        artifact, _reader = _seed(conn, _Row(state="SHARED"))
        session = service.begin_session(read_set=[artifact], owner=owner, created_at_tick=1)
        won, _signals = service.session_commit(session.session_token, artifact, "late", caller=owner)
        assert won.version == 2
        assert service.enforce_session_liveness(current_tick=_clock(conn), heartbeat_timeout_ticks=600) == 1
        refused = service.session_commit(session.session_token, artifact, "later", caller=owner)
        assert refused.reason == "session_invalidated"


# --- live: whose clock the stamps are on ---------------------------------------------------


@pytest.mark.real_substrate
@pytest.mark.parametrize("sent", [1_000, 4_000_000_000_000], ids=["far-behind", "far-ahead"])
def test_every_stamp_on_a_row_is_the_stores_clock_whatever_tick_is_sent(store, sent: int) -> None:
    """A grant, a transient mark, a reclamation record and the reclaim a sweep
    trigger records, in that order."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state="SHARED"))
        stamps = [_clock(conn)]
        for writer in ("grant", "transient", "reclamation"):
            _STAMPING_WRITERS[writer](reg, artifact, agent, sent)
        stamps += [reg.granted_at_tick(agent, artifact), reg.get_transient_tick(artifact, agent)]
        stamps.append(reg.get_last_reclamation(agent, artifact)[1])
        reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="reclaim_max_hold", tick=sent)
        trigger, reclaimed_at = reg.get_last_reclamation(agent, artifact)
        stamps += [reclaimed_at, _clock(conn)]
    assert trigger == "reclaim_max_hold" and stamps == sorted(stamps), stamps


@pytest.mark.real_substrate
def test_a_grant_is_stamped_when_it_is_taken_and_not_when_it_changes_form(store) -> None:
    """A holder that moves between EXCLUSIVE and MODIFIED has held since it
    was granted; leaving both clears the stamp and the next grant takes a new
    one."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(grant_age=_OLD))
        granted_at = _pair(conn, artifact, agent).granted_at
        for state in (MESIState.MODIFIED, MESIState.EXCLUSIVE):
            reg.set_agent_state(artifact, agent, state, trigger="write", tick=7)
            assert _pair(conn, artifact, agent).granted_at == granted_at, state
        reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="write", tick=7)
        assert _pair(conn, artifact, agent).granted_at is None
        reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=7)
        assert _pair(conn, artifact, agent).granted_at >= granted_at + _OLD


_READ_STAMP: dict[str, Callable[[PostgresArtifactRegistry, UUID, UUID], int]] = {
    "grant": lambda reg, artifact, agent: reg.granted_at_tick(agent, artifact),
    "transient": lambda reg, artifact, agent: reg.get_transient_tick(artifact, agent),
    "reclamation": lambda reg, artifact, agent: reg.get_last_reclamation(agent, artifact)[1],
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("writer", sorted(_READ_STAMP))
def test_a_stamp_is_read_once_the_wait_for_the_artifact_is_over(store, writer: str) -> None:
    """Otherwise a grant that waited out another holder would start its time
    with the wait already spent."""
    reg = _patient(store)
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state="SHARED"))
        with _holding(store, _LOCK_ANCHOR, (_TENANT, artifact.hex)) as blocker:
            asked = _Asked(lambda: _STAMPING_WRITERS[writer](reg, artifact, agent, 7))
            _require_wait(store, _backend_pid(reg), asked)
            waiting = _clock(conn)
            time.sleep(1.1)
            released = _clock(conn)
            blocker.commit()
        assert asked.answer() is None
        assert released > waiting, "cannot tell: the wait ended in the second it began"
        assert released <= _READ_STAMP[writer](reg, artifact, agent) <= _clock(conn)


@pytest.mark.real_substrate
def test_a_heartbeat_that_waited_never_stores_an_earlier_time_than_the_one_it_waited_for(store) -> None:
    """The second heartbeat asks first and waits for the agent's row. The
    first, which holds it, stamps a second later and commits. The one that
    waited is stamped after it, not at the time it asked."""
    reg = _patient(store)
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(beat_age=_OLD))
        row = f"SELECT 1 FROM {_SCHEMA}.heartbeats WHERE tenant_id = %s AND agent = %s FOR UPDATE"
        with _holding(store, row, (_TENANT, agent.hex)) as first:
            asked = _Asked(lambda: reg.record_heartbeat(agent, 7))
            _require_wait(store, _backend_pid(reg), asked)
            waiting = _clock(conn)
            time.sleep(1.1)
            first.execute(f"SELECT {_SCHEMA}.record_heartbeat(%s, %s, 7)", (_TENANT, agent.hex))
            (beat,) = first.execute(f"SELECT last_tick FROM {_SCHEMA}.heartbeats WHERE agent = %s", (agent.hex,)).fetchone()
            first.commit()
        assert asked.answer() is None
        assert beat > waiting, "cannot tell: both heartbeats fell in one second"
        assert beat <= reg.last_heartbeat_tick(agent) <= _clock(conn)


@pytest.mark.real_substrate
def test_a_stamp_from_a_clock_that_ran_ahead_lasts_only_until_the_next_heartbeat(store) -> None:
    """A store of the released version whose holder's last heartbeat came from
    a host an hour ahead. After the upgrade the holder is kept while that
    stamp stands; its next heartbeat brings the stamp back to the store's
    time, and from there a silence ends the grant as any other."""
    with store.owner() as conn:
        conn.execute(f"DROP SCHEMA {_SCHEMA} CASCADE")
        conn.execute(_kept_script(2, _SCHEMA))
        artifact, agent = _seed(conn, _Row(beat_age=-3_600))
        conn.execute(provisioning.render_upgrade_sql(_SCHEMA, provisioning._PROVISIONING_ROLE))
        reg = store.registry()
        assert reg.last_heartbeat_tick(agent) > _clock(conn) + 3_000
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) is None

        before = _clock(conn)
        reg.record_heartbeat(agent, 7)
        assert before <= reg.last_heartbeat_tick(agent) <= _clock(conn)
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) is None
        conn.execute(f"UPDATE {_SCHEMA}.heartbeats SET last_tick = last_tick - 600")
        assert reg.sweep_pair(artifact, agent, _THRESHOLDS) == "reclaim_heartbeat"


# --- live: what a forget leaves behind -----------------------------------------------------


_HORIZON = 300  # seconds a mark outlives its forget, at least

_MARK = f"""INSERT INTO {_SCHEMA}.forgotten_agents (tenant_id, agent, forgotten_at) VALUES (%s, %s, {_CLOCK} - %s::bigint)
    ON CONFLICT (tenant_id, agent) DO UPDATE SET forgotten_at = excluded.forgotten_at"""


def _mark(conn, agent: UUID, age: int, tenant: str = _TENANT) -> None:
    """The mark a forget ``age`` seconds ago would have left."""
    conn.execute(_MARK, (tenant, agent.hex, age))


def _marks(conn, tenant: str = _TENANT) -> dict[str, int]:
    """When each agent of the tenant was last forgotten."""
    return dict(conn.execute(f"SELECT agent, forgotten_at FROM {_SCHEMA}.forgotten_agents WHERE tenant_id = %s", (tenant,)))


def _sweep(reg: PostgresArtifactRegistry) -> list[str | None]:
    """One whole sweep: each listed pair judged once."""
    return [reg.sweep_pair(*pair, _THRESHOLDS) for pair in reg.sweep_candidates(_THRESHOLDS)]


def _read(reg: PostgresArtifactRegistry, artifact: UUID, agent: UUID) -> object:
    return reg.set_agent_state(artifact, agent, MESIState.SHARED, trigger="fetch", tick=7)


@pytest.mark.real_substrate
def test_sweep_reclaims_the_shared_row_forget_left(store) -> None:
    """A forget reads the agent's files once and then takes their anchors. A
    read granted to the agent on a file it had no row on, landing after that,
    survives the forget; the next sweep ends it, and moves no generation,
    records no reclaim and leaves no notice. The mark that says so is stamped
    when the forget went on, not when it began to wait."""
    reg, peer = _patient(store), store.registry()
    with store.owner() as conn:
        known, agent = _seed(conn, _Row(state="SHARED"))
        fresh, _other = _seed(conn, _Row(state="SHARED"))
        with _holding(store, _LOCK_ANCHOR, (_TENANT, known.hex)) as blocker:
            asked = _Asked(lambda: reg.forget_agent(agent))
            _require_wait(store, _backend_pid(reg), asked)
            waiting = _clock(conn)
            _read(peer, fresh, agent)
            time.sleep(1.1)
            released = _clock(conn)
            blocker.commit()
        assert asked.answer() == 1
        assert released > waiting, "cannot tell: the wait ended in the second it began"
        assert released <= _marks(conn)[agent.hex] <= _clock(conn)
        assert _pair(conn, fresh, agent).state == "SHARED"

        assert _sweep(reg) == ["forgotten"]
        assert _pair(conn, fresh, agent) == _Pair("INVALID", 0, None, None, None, None)
        assert _rows(conn)["pending_notices"] == []
        assert _sweep(reg) == []


@pytest.mark.real_substrate
def test_sweep_reclaims_a_read_that_waited_for_the_forget_itself(store) -> None:
    """The other order: the read asks for a file the forget holds, waits, and
    lands once the forget is over, on a row the forget removed."""
    reg = _patient(store)
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state="SHARED"))
        with _holding(store, f"SELECT {_SCHEMA}.forget_agent(%s, %s)", (_TENANT, agent.hex)) as forgetting:
            asked = _Asked(lambda: _read(reg, artifact, agent))
            _require_wait(store, _backend_pid(reg), asked)
            forgetting.commit()
        asked.answer()
        assert _pair(conn, artifact, agent).state == "SHARED"
        assert _sweep(reg) == ["forgotten"]
        assert _pair(conn, artifact, agent) == _Pair("INVALID", 0, None, None, None, None)


@pytest.mark.real_substrate
def test_sweep_keeps_a_session_committers_shared_row(store) -> None:
    """A committer that never sent a heartbeat is no forgotten agent, so its
    reads stay whoever else in the tenant is forgotten."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, committer = _seed(conn, _Row(state="SHARED", beat_age=None))
        reg.forget_agent(uuid4())
        assert _sweep(reg) == [] and len(_marks(conn)) == 1
        assert _pair(conn, artifact, committer).state == "SHARED"


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    ("mark_age", "row", "stays"),
    [
        (_HORIZON - 5, None, True),
        (_HORIZON, None, False),
        (_HORIZON, _Row(state="INVALID"), False),
        (_HORIZON, _Row(state="SHARED"), True),
        (_HORIZON, _Row(state="INVALID", transient_age=0), True),
        (900, _Row(grant_age=900 - _HORIZON), True),
        (900, _Row(state="MODIFIED", grant_age=900 - _HORIZON), True),
        (900, _Row(grant_age=900 - _HORIZON - 5), False),
        (900, _Row(grant_age=None), True),
    ],
    ids=[
        "young", "at-the-horizon", "only-an-invalid-copy", "still-reading", "mid-transition",
        "granted-by-the-horizon", "modified-by-the-horizon", "granted-after-it", "no-grant-time",
    ],
)
def test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards(
    store, mark_age: int, row: _Row | None, stays: bool
) -> None:
    """A write grant taken by the horizon keeps the mark, for a peer's read can
    still turn it into a read nothing else would end. One taken later is a
    returning agent's own, and one with no grant time cannot say which."""
    reg = store.registry()
    with store.owner() as conn:
        _artifact, agent = _seed(conn, row) if row else (None, uuid4())
        _mark(conn, agent, mark_age)
        reg.sweep_candidates(_THRESHOLDS)
        assert (agent.hex in _marks(conn)) is stays


@pytest.mark.real_substrate
def test_a_write_grant_taken_just_after_the_forget_is_ended_once_a_peer_makes_it_a_read(store) -> None:
    """The agent's last edit lands just after the forget, with a heartbeat, on
    a file nobody else wants, and outlives the horizon. A peer's read then
    leaves the agent a reader, which only the mark can still end."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(grant_age=_HORIZON + 10))
        _mark(conn, agent, _HORIZON + 11)
        assert _sweep(reg) == [] and agent.hex in _marks(conn)

        reg.set_agent_state(artifact, agent, MESIState.SHARED, trigger="fetch", tick=7)
        assert _sweep(reg) == ["forgotten"]
        assert _pair(conn, artifact, agent)[:3] == ("INVALID", 0, None)
        assert _sweep(reg) == [] and _marks(conn) == {}


@pytest.mark.real_substrate
def test_a_forgotten_identity_used_again_loses_each_read_at_the_next_sweep(store) -> None:
    """Declared limit. An identity that was ended and is used again keeps its
    mark for as long as it reads between sweeps, long past the horizon, and
    every sweep ends its reads, which it then takes again."""
    reg = store.registry()
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state="INVALID"))
        _mark(conn, agent, 10 * _HORIZON)
        for _ in range(2):
            _read(reg, artifact, agent)
            assert _sweep(reg) == ["forgotten"]
            assert _pair(conn, artifact, agent).state == "INVALID" and agent.hex in _marks(conn)


@pytest.mark.real_substrate
def test_a_mark_and_the_reads_it_ends_belong_to_one_tenant(store) -> None:
    """The same identity in two tenants is two agents: a sweep of one tenant
    neither ends the other's reads nor drops its marks."""
    here, there = store.registry(), store.registry(_OTHER_TENANT)
    with store.owner() as conn:
        artifact, agent = _seed(conn, _Row(state="SHARED"))
        _mark(conn, agent, 2 * _HORIZON, _OTHER_TENANT)
        assert _sweep(here) == [] and agent.hex in _marks(conn, _OTHER_TENANT)
        assert _pair(conn, artifact, agent).state == "SHARED"
        assert _sweep(there) == [] and _marks(conn, _OTHER_TENANT) == {}


@pytest.mark.real_substrate
def test_forgetting_twice_keeps_the_later_stamp(store) -> None:
    reg, agent = store.registry(), uuid4()
    with store.owner() as conn:
        _mark(conn, agent, 100)
        before = _clock(conn)
        assert reg.forget_agent(agent) == 0
        assert before <= _marks(conn)[agent.hex] <= _clock(conn)
        _mark(conn, agent, -100)
        ahead = _marks(conn)
        assert reg.forget_agent(agent) == 0
        assert _marks(conn) == ahead


@pytest.mark.real_substrate
def test_a_refused_forget_leaves_no_mark_and_a_heartbeat_does_not_clear_one(store) -> None:
    reg = store.registry()
    with store.owner() as conn:
        _artifact, holder = _seed(conn)
        with pytest.raises(ForgetRefused):
            reg.forget_agent(holder)
        assert _marks(conn) == {}

        agent = uuid4()
        reg.forget_agent(agent)
        marked = _marks(conn)
        reg.record_heartbeat(agent, 7)
        reg.sweep_candidates(_THRESHOLDS)
        assert _marks(conn) == marked and list(marked) == [agent.hex]


# --- live: the coordinator's own loop -----------------------------------------------------


class _Beating:
    """An agent's heartbeats, and the longest the store can have gone without
    one: from the start of one call to the end of the next."""

    def __init__(self, reg: PostgresArtifactRegistry, agent: UUID, since: float) -> None:
        self._reg, self._agent, self._since, self.longest_gap = reg, agent, since, 0.0

    def send(self) -> None:
        tick, started = self._reg.store_clock(), time.monotonic()
        self._reg.record_heartbeat(self._agent, tick)
        self.end_gap()
        self._since = started

    def end_gap(self) -> None:
        self.longest_gap = max(self.longest_gap, time.monotonic() - self._since)


@pytest.mark.real_substrate
def test_the_sweep_loop_reclaims_the_silent_holder_and_keeps_the_beating_one(store, monkeypatch) -> None:
    """The coordinator's loop over a real store with a two-second lease: the
    agent that stops sending is reclaimed, told so and counted, and the one
    that keeps sending holds on for three leases more. The tick the loop reads from
    this host's clock is an hour behind, and changes nothing."""
    from ccs.adapters.claude_code import coordinator_server, foreign_write_detector, lifecycle  # noqa: PLC0415

    monkeypatch.setattr(foreign_write_detector, "run_detection_pass", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr(coordinator_server, "monotonic_seconds", lambda: int(time.time()) - 3_600)
    counted: list[str] = []
    reg, agents = store.registry(), store.registry()
    coordinator = SimpleNamespace(
        shutting_down=False, registry=reg, service=CoordinatorService(reg), record_sweep_reclaim=counted.append
    )
    config = replace(
        lifecycle.LifecycleConfig(), sweep_interval_sec=0.2, transient_timeout_sec=2, grant_heartbeat_timeout_sec=2,
        grant_max_hold_sec=600,
    )
    with store.owner() as conn:
        seeded_from = time.monotonic()
        silent, beating = _seed(conn), _seed(conn)
        heartbeats = _Beating(agents, beating[1], seeded_from)
        loop = threading.Thread(target=lifecycle._sweep_loop, args=(SimpleNamespace(coordinator=coordinator), config))
        loop.start()
        try:
            reclaimed_at, deadline = None, time.monotonic() + 20
            while time.monotonic() < deadline and (reclaimed_at is None or time.monotonic() < reclaimed_at + 6):
                heartbeats.send()
                if reclaimed_at is None and _pair(conn, *silent).state == "INVALID":
                    reclaimed_at = time.monotonic()
                time.sleep(0.1)
        finally:
            coordinator.shutting_down = True
            loop.join(timeout=10)
            heartbeats.end_gap()
        assert not loop.is_alive() and reclaimed_at is not None
        assert _pair(conn, *silent)[:3] == ("INVALID", 1, "reclaim_heartbeat")
        kept = _pair(conn, *beating)[:3]
        # Stamps are whole seconds, so a two-second lease can end after one.
        if kept != ("EXCLUSIVE", 0, None) and heartbeats.longest_gap >= 1:
            pytest.fail(f"cannot tell: this run paused {heartbeats.longest_gap:.1f} s between two heartbeats")
        assert kept == ("EXCLUSIVE", 0, None)
    assert counted == ["reclaim_heartbeat"]
    assert agents.peek_preemption_notice(silent[1], silent[0])[0] == coordinator_server.SWEEP_RECLAMATION_PREEMPTER_ID


# --- live: a coordinator whose own clock is wrong --------------------------------------


_HOUR, _DAY = 3_600, 86_400
_ON_DISK = b"v1\nbytes nobody committed\n"
# Two files the coordinator denies reads of, and two it only warns about.
_STRICT_FILES = ("data/strict/active.md", "data/strict/quiet.md")
_WARN_FILES = ("data/active.md", "data/quiet.md")


@dataclass(frozen=True)
class _Served:
    """A coordinator serving from a real store, on a host whose clock is
    ``skew`` seconds off the store's."""

    server: object
    store: object
    tenant: str
    skew: int

    @contextmanager
    def owner(self) -> Iterator:
        import psycopg  # noqa: PLC0415 - the live half needs the extra

        with psycopg.connect(self.store.owner_dsn, autocommit=True) as conn:
            yield conn

    def ask(self, route: str, path: str, **body: object) -> dict:
        from ccs.cli._coherence_client import post, resolve_endpoint  # noqa: PLC0415

        return post(resolve_endpoint(self.server.coordinator_root), route, {"session_id": str(uuid4()), "path": path, **body})

    def status(self) -> dict:
        from ccs.cli._coherence_client import get, resolve_endpoint  # noqa: PLC0415

        operator = {"Coherence-Local-Operator": "true"}
        return get(resolve_endpoint(self.server.coordinator_root), "/status?detail=full", extra_headers=operator)

    def peer_writing(self, path: str, beat_age: int) -> UUID:
        """``path`` recorded, other bytes on disk, and a peer that took it for
        a write and last sent a heartbeat ``beat_age`` seconds ago."""
        recorded = (self.server.coordinator_root / path).read_bytes()
        assert self.ask("/hooks/pre-read", path, content_hash=sha256_hex(recorded))["status"] == "fresh"
        (self.server.coordinator_root / path).write_bytes(_ON_DISK)
        artifact, peer = self.server.registry.lookup_artifact_id_by_name(path), uuid4()
        self.server.registry.set_agent_state(artifact, peer, MESIState.EXCLUSIVE, trigger="write", tick=0)
        with self.owner() as conn:
            conn.execute(
                f"INSERT INTO {self.store.schema}.heartbeats (tenant_id, agent, last_tick) "
                f"VALUES (%s, %s, {_CLOCK} - %s::bigint)",
                (self.tenant, peer.hex, beat_age),
            )
        return artifact


@pytest.fixture(params=[-2 * _DAY, 2 * _DAY], ids=["host-behind", "host-ahead"])
def served(request, tmp_path, monkeypatch) -> Iterator[_Served]:
    """The coordinator over a git workspace, both of its clocks shifted."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    from ccs.adapters.claude_code import coordinator_server, hook_payloads  # noqa: PLC0415
    from ccs.adapters.claude_code.backend_pin import read_pin  # noqa: PLC0415

    _hold_the_workspace_lock(tmp_path)
    (tmp_path / ".coherence/tracked.yaml").write_text("- data/**\n")
    (tmp_path / ".coherence/strict_mode.yaml").write_text("- data/strict/**\n")
    (tmp_path / "data/strict").mkdir(parents=True)
    for path in (*_STRICT_FILES, *_WARN_FILES):
        (tmp_path / path).write_bytes(b"v1\n")
    identity = ("-c", "user.email=t@example.com", "-c", "user.name=t")
    for command in (("init", "-q"), ("add", "data"), (*identity, "commit", "-qm", "seed")):
        subprocess.run(["git", "-C", str(tmp_path), *command], check=True, capture_output=True)
    shifted = int(time.time()) + request.param
    monkeypatch.setattr(coordinator_server, "monotonic_seconds", lambda: shifted)
    monkeypatch.setattr(hook_payloads, "now_unix", lambda: float(shifted))
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        server = coordinator_server.CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
        try:
            server.serve_in_thread()
            write_coordinator_pid_file(tmp_path / ".coherence", server.port, pid=os.getpid())
            yield _Served(server, store, read_pin(tmp_path).tenant, request.param)
        finally:
            server.shutdown()


@pytest.mark.real_substrate
def test_the_operator_view_and_the_sweeps_log_are_on_the_stores_clock(served, caplog) -> None:
    """The view names the store's time, and lists a row that has only a
    reclaim for a day by it. The sweep logs the same clock."""
    from ccs.adapters.claude_code import lifecycle  # noqa: PLC0415

    config = replace(lifecycle.LifecycleConfig(), transient_timeout_sec=600, grant_heartbeat_timeout_sec=600)
    schema = served.store.schema
    with served.owner() as conn:
        silent = [_seed(conn, _Row(beat_age=_OLD, tenant=served.tenant), schema) for _ in range(2)]
        before = _clock(conn)
        with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
            assert lifecycle._sweep_stable_grants(served.server, config, int(time.time()) + served.skew) == 2
        conn.execute(
            f"UPDATE {schema}.agent_states SET last_reclaim_tick = last_reclaim_tick - %s WHERE tenant_id = %s AND agent = %s",
            (_DAY + _HOUR, served.tenant, silent[1][1].hex),
        )
        body = served.status()
        after = _clock(conn)

    logged = [int(tick) for tick in re.findall(r"sweep reclaimed grant: .*? tick=(\d+) ", caplog.text)]
    assert len(logged) == 2 and all(before <= tick <= after for tick in logged), logged
    assert type(body["store_clock_unix_ts"]) is int and before <= body["store_clock_unix_ts"] <= after
    listed = {row["agent_id"]: row["reclaimed"] for row in body["sessions"]}
    (cause,) = listed[str(silent[0][1])].values()
    assert cause["trigger"] == "reclaim_heartbeat" and before <= cause["reclaimed_at_unix_ts"] <= after
    assert str(silent[1][1]) not in listed


@pytest.mark.real_substrate
def test_the_hooks_and_the_detection_pass_judge_a_write_in_flight_by_the_stores_clock(served) -> None:
    """A peer whose heartbeat the store has not yet seen grow old explains bytes
    nobody committed, and one an hour quiet does not."""
    from ccs.adapters.claude_code.foreign_write_detector import run_detection_pass  # noqa: PLC0415

    # An hour ahead rather than now, so no slow run lets it fall quiet.
    ages = (-_HOUR, _HOUR)
    artifacts = [
        served.peer_writing(path, age) for files in (_STRICT_FILES, _WARN_FILES) for path, age in zip(files, ages, strict=True)
    ]
    counted = run_detection_pass(
        served.server, now_unix=time.time() + served.skew, window_sec=10.0, poll_budget_sec=30.0, stat_cache={},
        reported_faults=set(), tick_clock={}, max_gap_sec=1_000_000.0,
    )
    denials = [
        served.ask("/hooks/pre-read", path, content_hash=sha256_hex(_ON_DISK))["hookSpecificOutput"]["permissionDecisionReason"]
        for path in _STRICT_FILES
    ]
    edits = [served.ask("/hooks/pre-edit", path) for path in _WARN_FILES]

    assert counted == 4
    outcomes = served.server.registry.foreign_write_totals()
    assert [outcomes[artifact] for artifact in artifacts] == [{"lag_suppressed": 1}, {"foreign": 1}] * 2
    assert ["another agent is writing" in reason for reason in denials] == [True, False], denials
    assert [edit.get("disk_differs", False) for edit in edits] == [False, True], edits
