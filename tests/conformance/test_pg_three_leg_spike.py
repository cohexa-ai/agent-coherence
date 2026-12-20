# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Postgres three-leg boundary spike — operator-run, research-only (U1–U3).

Adjudicates the origin BRD's §9.2 mechanism claim with evidence: a
``SECURITY DEFINER`` plpgsql function plus a written anchor row delivers the
full three-leg deny (version-CAS, grant arbitration, read-generation fence) as
one atomic step at READ COMMITTED — and the naive single-statement construction
demonstrably loses the grant leg. Plan:
``docs/plans/2026-09-01-1824-test-pg-three-leg-spike-plan.md``.

It provisions from the library: the fixture applies
``ccs.coordinator.postgres.provisioning.render_provisioning_sql``'s script with
one execute, so this module is the live regression for exactly the SQL the
library emits until the binding's own tests port it.

Requires ``CCS_TEST_PG_DSN`` (owner DSN; a local throwaway container is the
documented default) and the ``coherent-row`` extra. Without either, every test
skips and the module still collects cleanly. Serial-only: provisioning DDL
drops and recreates one shared schema, so the module is not xdist-safe.

Driver-error hygiene: surfaced classifications carry the exception TYPE only —
never the driver message, which may embed the DSN password (the shipped
``CoherentRow._scrubbed`` discipline).
"""

from __future__ import annotations

import os
import statistics
import threading
import time
import warnings

import pytest

from ccs.coordinator.postgres.provisioning import MISSING_ARTIFACT_SQLSTATE
from ccs.testing.process_harness import ContenderSpec, ProcessRaceHarness
from tests.conformance.pg_spike_sql import (
    ARBITRATE_SQL,
    BUMP_OWNER_GENERATION_SQL,
    DROP_ONE_WRITER_INDEX_SQL,
    GRANT_TRANSITION_SQL,
    INSERT_ANCHOR_SQL,
    INSERT_ARTIFACT_SQL,
    LOCK_AGENT_STATE_ROW_SQL,
    LOCK_ARTIFACT_ROW_SQL,
    MUTANT_ARBITRATE_SQL,
    MUTANT_FN_NAME,
    NAIVE_COMMIT_CAS_SQL,
    OUTCOME_CORRUPTION,
    OUTCOME_OTHER_HOLDER,
    OUTCOME_STALE_READ_GENERATION,
    OUTCOME_VERSION_MISMATCH,
    OUTCOME_WIN,
    PAIR_READ_SQL,
    PROVISIONING_SQL,
    READ_AGENT_STATES_SQL,
    READ_ANCHOR_SQL,
    READ_ARTIFACT_SQL,
    RESET_ROWS_SQL,
    SPIKE_SCHEMA,
    build_bump_transition_ddl,
    build_mutant_arbitration_ddl,
)

pytestmark = pytest.mark.real_substrate

_ARTIFACT = "artifact-1"
_AGENT_A = "agent-a"
_AGENT_B = "agent-b"

# Client-side classification of a driver error whose server outcome is
# unresolved (KTD5) — a harness verdict, not a server outcome string.
_OUTCOME_UNKNOWN = "unknown"

_CONNECT_TIMEOUT_SEC = 10
_STATEMENT_TIMEOUT_MS = 15_000


def _connect(
    dsn: str,
    *,
    autocommit: bool,
    statement_timeout_ms: int = _STATEMENT_TIMEOUT_MS,
    application_name: str | None = None,
):
    """A bounded-wait connection: connect + per-statement timeouts ALWAYS set
    (KTD5). Arbitration calls use ``autocommit=True`` so the single SELECT is
    one self-contained transaction (KTD2); provisioning uses explicit commit.

    A connect failure surfaces the exception TYPE only: the DSN carries the
    password, driver connect errors may echo conninfo, and the harness
    transports child tracebacks — so the scrub lives at the ONE connect site.
    """
    import psycopg  # noqa: PLC0415 - lazy so collection never needs the extra

    kwargs: dict[str, object] = {}
    if application_name is not None:
        kwargs["application_name"] = application_name
    try:
        return psycopg.connect(
            dsn,
            autocommit=autocommit,
            connect_timeout=_CONNECT_TIMEOUT_SEC,
            options=f"-c statement_timeout={statement_timeout_ms}",
            **kwargs,
        )
    except Exception as exc:  # noqa: BLE001 - re-raised scrubbed
        raise RuntimeError(
            f"spike connect failed with {type(exc).__name__}; "
            "details suppressed to avoid leaking DSN credentials"
        ) from None


@pytest.fixture(scope="module")
def spike_pg():
    """Provision the spike schema + functions ONCE for the module (the schema
    is immutable; per-test isolation is the row truncate below — the module is
    declared serial, so module scope adds no parallelism hazard).

    The library's provisioning script, sent as one execute, and the bump
    scaffold apply in ONE transaction, so no function is ever visible before
    its privileges are set.
    Fails loudly when the server's default isolation is not READ COMMITTED —
    every claim this spike adjudicates is isolation-specific.
    """
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CCS_TEST_PG_DSN (owner DSN) to run the pg three-leg spike")
    pytest.importorskip("psycopg", reason="the spike needs the coherent-row extra (psycopg v3)")

    with _connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {SPIKE_SCHEMA} CASCADE")
            cur.execute(PROVISIONING_SQL)
            cur.execute(build_bump_transition_ddl())
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("SHOW transaction_isolation")
            (isolation,) = cur.fetchone()
        if isolation != "read committed":
            pytest.fail(
                f"spike requires the Postgres default READ COMMITTED, got {isolation!r}; "
                "the construction's claims are isolation-specific — do not run it elsewhere"
            )
    try:
        yield dsn
    finally:
        with _connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {SPIKE_SCHEMA} CASCADE")


@pytest.fixture(autouse=True)
def _clean_rows(spike_pg):
    """Per-test isolation over the module-scoped schema: rows start empty."""
    with _connect(spike_pg, autocommit=True) as c, c.cursor() as cur:
        cur.execute(RESET_ROWS_SQL)


@pytest.fixture
def conn(spike_pg):
    """An autocommit connection for direct-call tests (KTD2's client shape)."""
    with _connect(spike_pg, autocommit=True) as c:
        yield c


@pytest.fixture(scope="module")
def baseline_sec(spike_pg) -> float:
    """The uncontended arbitration-call floor for the loser-elapsed fallback
    signal (KTD6) — a property of the server/DSN, measured once per module."""
    samples = []
    with _connect(spike_pg, autocommit=True) as c:
        for i in range(3):
            with c.cursor() as cur:
                cur.execute(RESET_ROWS_SQL)
            _seed(c)
            started = time.monotonic()
            _arbitrate(c, agent=f"baseline-{i}", expected_version=1)
            samples.append(time.monotonic() - started)
    return statistics.median(samples)


def _seed(conn, *, version: int = 1, owner_generation: int = 0) -> None:
    """Single-threaded pre-race seeding (KTD4): artifact + anchor rows."""
    with conn.cursor() as cur:
        cur.execute(INSERT_ARTIFACT_SQL, (_ARTIFACT, version, owner_generation))
        cur.execute(INSERT_ANCHOR_SQL, (_ARTIFACT,))


def _grant(conn, agent: str, state: str) -> None:
    """Seed or change a grant through the sanctioned anchor lock chain. Every
    seeded grant must land: a refused one would leave the scenario unseeded."""
    with conn.cursor() as cur:
        cur.execute(GRANT_TRANSITION_SQL, (_ARTIFACT, agent, state))
        assert cur.fetchone() == (OUTCOME_WIN,), (agent, state)


def _seed_zombie(conn, agent: str) -> None:
    """An agent that held the artifact, so it captured the current owner
    generation as its claim, and then let it go without moving the owner
    generation: INVALID, its claim still recorded."""
    _grant(conn, agent, "EXCLUSIVE")
    _grant(conn, agent, "INVALID")


def _arbitrate(conn, *, agent: str, expected_version: int, content_hash: str = "h", commit_token: str = "t"):
    with conn.cursor() as cur:
        cur.execute(ARBITRATE_SQL, (_ARTIFACT, agent, expected_version, content_hash, commit_token))
        return cur.fetchone()


def _snapshot(conn):
    """Everything the no-mutation guarantee covers: the artifacts row and the
    agent_states rows. The anchor row is deliberately EXCLUDED — a denied call
    still commits its anchor bump by design (the lock chain IS a write)."""
    with conn.cursor() as cur:
        cur.execute(READ_ARTIFACT_SQL, (_ARTIFACT,))
        artifact = cur.fetchone()
        cur.execute(READ_AGENT_STATES_SQL, (_ARTIFACT,))
        states = cur.fetchall()
    return artifact, states


def _anchor_count(conn) -> int:
    with conn.cursor() as cur:
        cur.execute(READ_ANCHOR_SQL, (_ARTIFACT,))
        (count,) = cur.fetchone()
    return count


# --- U1: single-process leg proofs ------------------------------------------


def test_win_bumps_version_and_lands_payload_and_grant(conn) -> None:
    _seed(conn, version=1)
    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=1, content_hash="c1", commit_token="tok1")
    assert (outcome, current) == (OUTCOME_WIN, 2)
    artifact, states = _snapshot(conn)
    assert artifact == (2, 0, "c1", "tok1")
    assert states == [(_AGENT_A, "SHARED", None)], "the winner ends SHARED in the same step, its claim untouched"


def test_expected_behind_yields_version_mismatch_without_mutation(conn) -> None:
    _seed(conn, version=1)
    assert _arbitrate(conn, agent=_AGENT_A, expected_version=1)[0] == OUTCOME_WIN  # version is now 2
    before = _snapshot(conn)
    anchor_before = _anchor_count(conn)

    outcome, current = _arbitrate(conn, agent=_AGENT_B, expected_version=1, content_hash="loser")
    assert (outcome, current) == (OUTCOME_VERSION_MISMATCH, 2)
    assert _snapshot(conn) == before, "a denied CAS must not touch artifacts or agent_states"
    assert _anchor_count(conn) == anchor_before + 1, "the denied call still commits its anchor bump"


@pytest.mark.parametrize("holder_state", ["EXCLUSIVE", "MODIFIED"])
def test_peer_holder_yields_other_holder_without_mutation(conn, holder_state) -> None:
    # BOTH halves of the M/E holder predicate must deny — a suite that only
    # ever seeds EXCLUSIVE would stay green if MODIFIED fell out of the tuple.
    _seed(conn, version=1)
    _grant(conn, _AGENT_B, holder_state)
    before = _snapshot(conn)

    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=1)
    assert (outcome, current) == (OUTCOME_OTHER_HOLDER, 1)
    assert _snapshot(conn) == before


def test_superseded_generation_with_version_unmoved_yields_stale_read_generation(conn) -> None:
    _seed(conn, version=1, owner_generation=0)
    _seed_zombie(conn, _AGENT_A)  # the zombie captured generation 0 at its acquire
    with conn.cursor() as cur:
        cur.execute(BUMP_OWNER_GENERATION_SQL, (_ARTIFACT,))  # the reclaim supersedes it
    before = _snapshot(conn)

    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=1)
    assert (outcome, current) == (OUTCOME_STALE_READ_GENERATION, 1), "fence fires exactly when the version is unmoved"
    assert _snapshot(conn) == before

    # Precedence pin (R4): once a peer commit MOVES the version, the same
    # zombie sees version_mismatch — the version leg fires first.
    assert _arbitrate(conn, agent=_AGENT_B, expected_version=1)[0] == OUTCOME_WIN
    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=1)
    assert (outcome, current) == (OUTCOME_VERSION_MISMATCH, 2)


def test_absent_read_generation_is_admitted(conn) -> None:
    # Contract verbatim: ABSENT is ADMITTED — version-CAS arbitrates it.
    _seed(conn, version=1, owner_generation=3)  # generations have moved; the writers never fenced
    # (a) No agent_states row at all: the plain OCC writer.
    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=1)
    assert (outcome, current) == (OUTCOME_WIN, 2)
    # (b) A row PRESENT with NULL read_generation: still absent, still admitted.
    # The win left A SHARED, so the grant leg is quiet and the fence
    # disposition is what decides.
    _grant(conn, _AGENT_A, "SHARED")
    _grant(conn, _AGENT_B, "SHARED")
    outcome, current = _arbitrate(conn, agent=_AGENT_B, expected_version=2)
    assert (outcome, current) == (OUTCOME_WIN, 3)


def test_corruption_ahead_and_outranks_other_holder(conn) -> None:
    _seed(conn, version=1)
    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=5)
    assert (outcome, current) == (OUTCOME_CORRUPTION, 1)

    # KTD8: precedence is only proven when legs genuinely COMPETE — corruption
    # must outrank a simultaneously-true other_holder condition.
    _grant(conn, _AGENT_B, "MODIFIED")
    before = _snapshot(conn)
    outcome, current = _arbitrate(conn, agent=_AGENT_A, expected_version=5)
    assert (outcome, current) == (OUTCOME_CORRUPTION, 1)
    assert _snapshot(conn) == before


def test_pair_read_returns_both_halves_from_one_statement(conn) -> None:
    _seed(conn, version=1, owner_generation=0)
    with conn.cursor() as cur:
        cur.execute(PAIR_READ_SQL, (_ARTIFACT,))
        assert cur.fetchone() == (1, 0)
        # A committed generation bump between two separate calls IS visible —
        # the atomicity claim lives in the single statement, not the session.
        cur.execute(BUMP_OWNER_GENERATION_SQL, (_ARTIFACT,))
        cur.execute(PAIR_READ_SQL, (_ARTIFACT,))
        assert cur.fetchone() == (1, 1)


def test_missing_artifact_is_a_loud_error_not_a_typed_outcome(conn) -> None:
    import psycopg  # noqa: PLC0415

    # No anchor row: the lock-chain entry itself refuses, loudly, with the
    # library's private missing-artifact code.
    with pytest.raises(psycopg.DatabaseError) as raised:
        _arbitrate(conn, agent=_AGENT_A, expected_version=1)
    assert raised.value.sqlstate == MISSING_ARTIFACT_SQLSTATE

    # Anchor present but artifact row missing: the STRICT pair-read refuses.
    with conn.cursor() as cur:
        cur.execute(INSERT_ANCHOR_SQL, (_ARTIFACT,))
    with pytest.raises(psycopg.errors.NoDataFound):  # SELECT ... INTO STRICT
        _arbitrate(conn, agent=_AGENT_A, expected_version=1)


def test_scaffold_bump_function_is_hardened_like_the_binding(conn) -> None:
    """The test-only generation bump runs as a definer too, so it carries the
    binding's hardening. The binding's own functions are checked, with
    non-superuser roles, in tests/coordinator/test_postgres_provisioning.py."""
    fn = "spike_bump_owner_generation"
    with conn.cursor() as cur:
        cur.execute(
            "SELECT prosecdef, proconfig, proacl::text[] FROM pg_proc "
            "WHERE proname = %s AND pronamespace = %s::regnamespace",
            (fn, SPIKE_SCHEMA),
        )
        row = cur.fetchone()
    assert row is not None, fn
    secdef, config, acl = row
    assert secdef is True, f"{fn} must be SECURITY DEFINER"
    assert config == [f"search_path={SPIKE_SCHEMA}, pg_temp"], f"{fn} search_path not pinned: {config}"
    # A NULL proacl means PUBLIC keeps its default EXECUTE; after the revoke it
    # must be non-NULL with no PUBLIC entry (grantee '' in acl text).
    assert acl is not None, f"{fn} has default ACLs: the revoke did not land"
    assert not any(entry.startswith("=") for entry in acl), f"{fn} still grants PUBLIC: {acl}"


# --- U2: negative control — the naive construction loses the grant leg ------
#
# The decisive interleaving is FORCED, never hoped for (delay-free by design):
#   1. Contender A takes the artifact's row lock with a non-version-bumping
#      UPDATE inside an open transaction.
#   2. Contender B fires the naive single statement and BLOCKS on that lock —
#      observed directly in pg_stat_activity, so B is provably in-flight
#      across A's commit (no scheduling coin-flip).
#   3. A writes an EXCLUSIVE grant via the sanctioned transition helper (the
#      anchor lock chain) and commits.
#   4. B's row re-check re-evaluates the version qual against A's committed
#      tuple, while the grant subquery keeps its pre-grant statement snapshot —
#      §9.2 predicts the admit lands.
#
# Refutation predicate: a DENY under exactly this interleaving is a genuine
# refutation of the origin's §9.2 mechanism claim (reported loudly, flags the
# C-3 pause). A run where the forcing did not hold is INCONCLUSIVE — rerun,
# never escalate. Never silently green either way.

_NAIVE_APP_NAME = "ccs-spike-naive"
_BLOCK_POLL_TIMEOUT_SEC = 10.0
_FORCED_INTERLEAVING_ATTEMPTS = 3


def _raise_contender_errors(result) -> None:
    """Surface the first child failure; a contender error is never a pass."""
    if result.errors:
        raise result.errors[0].error


def _await_backend_blocked(monitor_conn, application_name: str, timeout_sec: float = _BLOCK_POLL_TIMEOUT_SEC) -> bool:
    """True once a backend with ``application_name`` is observed in a Lock wait.

    Must run on an AUTOCOMMIT connection: backend-status views are frozen at
    first access within a transaction, so polling inside one would never see
    the state change.
    """
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        with monitor_conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE application_name = %s AND wait_event_type = 'Lock'",
                (application_name,),
            )
            (count,) = cur.fetchone()
        if count:
            return True
        time.sleep(0.02)
    return False


def _u2_locker_contender(ctx, dsn: str) -> dict:
    """Contender A: hold the artifact row lock, observe B blocked, then commit
    an EXCLUSIVE grant through the anchor lock chain while B waits."""
    conn = _connect(dsn, autocommit=False)
    try:
        monitor = _connect(dsn, autocommit=True)
    except Exception:
        conn.close()
        raise
    try:
        ctx.barrier_wait()  # phase 1: both contenders are running
        with conn.cursor() as cur:
            cur.execute(LOCK_ARTIFACT_ROW_SQL, (_ARTIFACT,))  # row lock held; version untouched
        ctx.barrier_wait()  # phase 2: the lock is provably held before B fires
        observed_blocked = _await_backend_blocked(monitor, _NAIVE_APP_NAME)
        with conn.cursor() as cur:
            cur.execute(GRANT_TRANSITION_SQL, (_ARTIFACT, _AGENT_A, "EXCLUSIVE"))
            assert cur.fetchone() == (OUTCOME_WIN,)
        conn.commit()  # B unblocks HERE, mid-flight across this grant commit
        return {"observed_blocked": observed_blocked}
    finally:
        monitor.close()
        conn.close()


def _u2_naive_contender(ctx, dsn: str) -> dict:
    """Contender B: fire the naive single-statement CAS+grant-check and report
    whether it admitted (rowcount 1) or denied (rowcount 0)."""
    conn = _connect(dsn, autocommit=True, application_name=_NAIVE_APP_NAME)
    try:
        ctx.barrier_wait()  # phase 1
        ctx.barrier_wait()  # phase 2: A holds the artifact row lock
        try:
            with conn.cursor() as cur:
                cur.execute(NAIVE_COMMIT_CAS_SQL, ("naive-c", "naive-t", _ARTIFACT, 1, _AGENT_B))
                rowcount = cur.rowcount
        except Exception as exc:  # noqa: BLE001 - classified, scrubbed (KTD5)
            return {"outcome": _OUTCOME_UNKNOWN, "error_type": type(exc).__name__}
        return {"rowcount": rowcount}
    finally:
        conn.close()


def _reset_rows(dsn: str) -> None:
    with _connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(RESET_ROWS_SQL)
        _seed(conn)


def test_naive_single_statement_loses_the_grant_leg(spike_pg) -> None:
    """R8 — and the origin §10 second-pass caveat this control discharges: the
    naive arm must admit a write while a peer's committed EXCLUSIVE grant
    should have denied it. This test PASSING means the naive construction
    FAILED in the predicted shape."""
    inconclusive: list[str] = []
    for _attempt in range(_FORCED_INTERLEAVING_ATTEMPTS):
        _reset_rows(spike_pg)
        harness = ProcessRaceHarness(timeout_sec=60.0)
        result = harness.race(
            [
                ContenderSpec(_u2_locker_contender, args=(spike_pg,)),
                ContenderSpec(_u2_naive_contender, args=(spike_pg,)),
            ]
        )
        _raise_contender_errors(result)
        locker = result.outcomes[0].value
        naive = result.outcomes[1].value

        if naive.get("outcome") == _OUTCOME_UNKNOWN:
            inconclusive.append(f"driver error {naive['error_type']} (unknown outcome)")
            continue
        if not locker["observed_blocked"]:
            inconclusive.append("naive backend never observed in a Lock wait")
            continue

        # The forcing held: B was provably blocked across A's grant commit.
        with _connect(spike_pg, autocommit=True) as check:
            with check.cursor() as cur:
                cur.execute(READ_ARTIFACT_SQL, (_ARTIFACT,))
                version, _gen, content_hash, _token = cur.fetchone()
                cur.execute(READ_AGENT_STATES_SQL, (_ARTIFACT,))
                states = {agent: state for agent, state, _g in cur.fetchall()}
        assert states.get(_AGENT_A) == "EXCLUSIVE", "scaffold broke: A's grant transition did not commit"

        if naive["rowcount"] == 0:
            pytest.fail(
                "SPIKE FINDING — §9.2 REFUTED: the naive single statement DENIED under the "
                "forced interleaving (blocked across a committed EXCLUSIVE grant, then rejected). "
                "The origin BRD's mechanism argument does not hold as stated; flag the C-3 pause "
                "and record this in the findings report before any backend scoping."
            )
        # The predicted lost arbitration: the naive statement admitted a write
        # while a peer held a committed EXCLUSIVE grant.
        assert naive["rowcount"] == 1
        assert version == 2 and content_hash == "naive-c", (
            "the admitted write should be the naive contender's payload"
        )
        return
    pytest.fail(
        "INCONCLUSIVE (not a §9.2 refutation): the forced interleaving could not be "
        f"established in {_FORCED_INTERLEAVING_ATTEMPTS} attempts ({'; '.join(inconclusive)}). Rerun the spike; "
        "do not escalate an unforced run to the C-3 pause."
    )


# --- U3: cross-process affirmative demonstration ----------------------------
#
# Two-phase contenders per the shipped pattern (the harness Barrier is
# reusable, and every contender in a race performs the same TWO waits, so the
# rendezvous counts always match): barrier 1 (everyone running),
# each contender pair-reads its comparands, barrier 2 (everyone holds the same
# pre-race version), optional delay, then ONE arbitration call on its own
# autocommit connection. Concurrent calls serialize on the anchor row lock;
# the loser's pair-read after the wait takes a fresh statement snapshot and
# sees the winner's committed bump — the mechanism under test, cross-process.

_U3_APP_PREFIX = "ccs-spike-u3"


class _LockWaitMonitor:
    """KTD6's primary affirmative signal: a parent-side connection samples
    pg_stat_activity during the race window; a contender backend seen with
    ``wait_event_type='Lock'`` proves the block-then-fresh-read path fired.
    Runs on an AUTOCOMMIT connection (backend-status views freeze at first
    access inside a transaction)."""

    def __init__(self, dsn: str, app_prefix: str = _U3_APP_PREFIX) -> None:
        self._dsn = dsn
        self._pattern = app_prefix + "%"
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.observed = False

    def __enter__(self) -> "_LockWaitMonitor":
        conn = _connect(self._dsn, autocommit=True)

        def _poll() -> None:
            try:
                while not self._stop.is_set():
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE application_name LIKE %s AND wait_event_type = 'Lock'",
                            (self._pattern,),
                        )
                        (count,) = cur.fetchone()
                    if count:
                        self.observed = True
                        return
                    time.sleep(0.005)
            finally:
                conn.close()

        self._thread = threading.Thread(target=_poll, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc_info) -> None:
        self._stop.set()
        assert self._thread is not None
        self._thread.join(timeout=5.0)


def _u3_arbitrate_contender(ctx, dsn: str, agent: str, payload: str, app_name: str) -> dict:
    """Generic racing committer: pair-read the comparand pre-barrier-2, then
    one arbitration SELECT on an autocommit connection (KTD2)."""
    import psycopg  # noqa: PLC0415

    conn = _connect(dsn, autocommit=True, application_name=app_name)
    try:
        ctx.barrier_wait()  # phase 1: everyone is running
        try:
            with conn.cursor() as cur:
                cur.execute(PAIR_READ_SQL, (_ARTIFACT,))
                read_version, _generation = cur.fetchone()
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            # KTD5 covers the pre-race read too — but the phase-2 rendezvous
            # must STILL happen before returning, or the sibling contenders
            # strand at the barrier until the harness timeout.
            ctx.barrier_wait()
            return {"agent": agent, "payload": payload, "outcome": _OUTCOME_UNKNOWN, "error_type": type(exc).__name__}
        ctx.barrier_wait()  # phase 2: everyone holds the same pre-race state
        ctx.delay()
        started = time.monotonic()
        try:
            with conn.cursor() as cur:
                cur.execute(ARBITRATE_SQL, (_ARTIFACT, agent, read_version, payload, f"tok-{agent}"))
                outcome, current = cur.fetchone()
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            # KTD5: the write MAY have landed server-side — classify, discard
            # the connection, and let the parent's authoritative read settle it.
            return {"agent": agent, "payload": payload, "outcome": _OUTCOME_UNKNOWN, "error_type": type(exc).__name__}
        return {
            "agent": agent,
            "payload": payload,
            "outcome": outcome,
            "current_version": current,
            "read_version": read_version,
            "elapsed": time.monotonic() - started,
        }
    finally:
        conn.close()


def _u3_grant_transition_contender(ctx, dsn: str, agent: str, state: str) -> dict:
    """Mid-race grant transition through the sanctioned anchor lock chain —
    INSERTs a NEW agent_states row, the phantom no row lock can see."""
    conn = _connect(dsn, autocommit=True, application_name=f"{_U3_APP_PREFIX}-grant")
    try:
        ctx.barrier_wait()  # phase 1
        ctx.barrier_wait()  # phase 2
        with conn.cursor() as cur:
            cur.execute(GRANT_TRANSITION_SQL, (_ARTIFACT, agent, state))
            (outcome,) = cur.fetchone()
        return {"agent": agent, "outcome": outcome}
    finally:
        conn.close()


def _u3_grant_locker_contender(ctx, dsn: str, agent: str, state: str) -> dict:
    """Forced-interleaving locker: hold an UNCOMMITTED grant transition (anchor
    lock + the given upsert), observe the function-arm contender blocked on the
    anchor, then commit mid-flight — the commit-across-a-blocked-peer shape at
    the construction's OWN serialization point. The granted state decides which
    leg the unblocked function lands on: an M/E grant forces other_holder; a
    non-holder SHARED transition leaves the ladder to fall through to the
    fence."""
    conn = _connect(dsn, autocommit=False)
    try:
        monitor = _connect(dsn, autocommit=True)
    except Exception:
        conn.close()
        raise
    try:
        ctx.barrier_wait()  # phase 1
        with conn.cursor() as cur:
            cur.execute(GRANT_TRANSITION_SQL, (_ARTIFACT, agent, state))  # uncommitted
            assert cur.fetchone() == (OUTCOME_WIN,)
        ctx.barrier_wait()  # phase 2: the anchor lock is provably held before B fires
        observed_blocked = _await_backend_blocked(monitor, f"{_U3_APP_PREFIX}-fn")
        conn.commit()  # B unblocks HERE, mid-flight across this grant commit
        return {"observed_blocked": observed_blocked}
    finally:
        monitor.close()
        conn.close()


def _u3_function_contender(ctx, dsn: str, agent: str) -> dict:
    """Forced-interleaving function arm: fires the arbitration function as the
    given agent while the locker holds the anchor; blocks at the function's
    FIRST statement."""
    import psycopg  # noqa: PLC0415

    conn = _connect(dsn, autocommit=True, application_name=f"{_U3_APP_PREFIX}-fn")
    try:
        ctx.barrier_wait()  # phase 1
        ctx.barrier_wait()  # phase 2: the locker holds the anchor lock
        try:
            with conn.cursor() as cur:
                cur.execute(ARBITRATE_SQL, (_ARTIFACT, agent, 1, "fn-c", "fn-t"))
                outcome, current = cur.fetchone()
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            return {"outcome": _OUTCOME_UNKNOWN, "error_type": type(exc).__name__}
        return {"outcome": outcome, "current_version": current}
    finally:
        conn.close()


def _fail_inconclusive_on_unknown(results) -> None:
    """KTD5: an unknown driver outcome is never a semantic verdict. The
    direct-assert races classify it INCONCLUSIVE — mirroring the forced
    interleavings' rerun discipline — instead of failing a typed assertion."""
    unknown = [r for r in results if r.get("outcome") == _OUTCOME_UNKNOWN]
    if unknown:
        pytest.fail(
            "INCONCLUSIVE (not a semantic verdict): a contender hit a driver error "
            f"({[r.get('error_type') for r in unknown]}); rerun the spike."
        )


def _signal_lock_wait_or_warn(observed: bool, results: list[dict], baseline_sec: float) -> None:
    """R9: report the affirmative lock-wait signal, warn (never fail) when
    unproven — barrier overlap alone is necessary but not sufficient."""
    if observed:
        return
    slowest_loser = max((r["elapsed"] for r in results if r["outcome"] != OUTCOME_WIN and "elapsed" in r), default=0.0)
    if slowest_loser > baseline_sec * 3 + 0.005:
        return
    warnings.warn(
        RuntimeWarning(
            "spike lock-wait path UNPROVEN this run: no contender backend was observed in a "
            "Lock wait and loser elapsed times are indistinguishable from the uncontended "
            "baseline. Barrier overlap proves process concurrency, not that the "
            "block-then-fresh-read path fired. The forced-interleaving contrast test carries "
            "the deterministic observation."
        ),
        stacklevel=2,
    )


def _race_committers(dsn: str, *, agents: list[str], delays: tuple[float, ...]) -> tuple[list[dict], bool]:
    assert len(delays) == len(agents), "one delay per contender"
    harness = ProcessRaceHarness(timeout_sec=60.0)
    with _LockWaitMonitor(dsn) as monitor:
        result = harness.race(
            [
                ContenderSpec(
                    _u3_arbitrate_contender,
                    args=(dsn, agent, f"payload-{agent}", f"{_U3_APP_PREFIX}-{i}"),
                    delay_seconds=delays[i],
                )
                for i, agent in enumerate(agents)
            ]
        )
    _raise_contender_errors(result)
    return [o.value for o in result.outcomes], monitor.observed


def _assert_exactly_one_winner(dsn: str, results: list[dict], *, pre_version: int = 1) -> None:
    """One winner, typed losses in the shipped precedence, and the parent's
    authoritative read settles what landed — including any unknown-outcome
    contender whose write may have landed after a driver error (KTD5)."""
    with _connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(READ_ARTIFACT_SQL, (_ARTIFACT,))
            version, _generation, content_hash, _token = cur.fetchone()
    wins = [r for r in results if r["outcome"] == OUTCOME_WIN]
    unknowns = [r for r in results if r["outcome"] == _OUTCOME_UNKNOWN]
    losers = [r for r in results if r["outcome"] not in (OUTCOME_WIN, _OUTCOME_UNKNOWN)]

    if version == pre_version and results and all(r["outcome"] == _OUTCOME_UNKNOWN for r in results):
        pytest.fail(
            "INCONCLUSIVE: every contender hit a driver error and no write landed "
            f"({[r['error_type'] for r in results]}); rerun the spike — not a lost-update verdict"
        )
    assert version == pre_version + 1, f"exactly one write must land, got version {version}: {results}"
    assert len(wins) <= 1, f"two winners is a lost update: {results}"
    # Peer-committed ⇒ the version leg fires first (the shipped precedence
    # pin): every typed loser must see version_mismatch. The winner ends
    # SHARED, so no loser can meet it as a holder either.
    assert all(r["outcome"] == OUTCOME_VERSION_MISMATCH for r in losers), results
    if wins:
        assert content_hash == wins[0]["payload"], "the winner's bytes did not survive — a loser left a trace"
        assert wins[0]["current_version"] == pre_version + 1
    else:
        # No typed winner: only an unknown-outcome contender may own the landed
        # write (the documented indeterminate case, settled authoritatively).
        assert unknowns, f"version moved with no winner and no unknown: {results}"
        assert content_hash in {u["payload"] for u in unknowns}, results


def test_race_two_contenders_exactly_one_winner(spike_pg, baseline_sec) -> None:
    _reset_rows(spike_pg)
    results, observed = _race_committers(spike_pg, agents=["r2-a", "r2-b"], delays=(0.0, 0.05))
    _assert_exactly_one_winner(spike_pg, results)
    _signal_lock_wait_or_warn(observed, results, baseline_sec)


def test_race_four_contenders_exactly_one_winner(spike_pg, baseline_sec) -> None:
    _reset_rows(spike_pg)
    results, observed = _race_committers(
        spike_pg, agents=["r4-a", "r4-b", "r4-c", "r4-d"], delays=(0.0, 0.02, 0.04, 0.06)
    )
    _assert_exactly_one_winner(spike_pg, results)
    _signal_lock_wait_or_warn(observed, results, baseline_sec)


def test_race_zero_delay_exactly_one_winner(spike_pg, baseline_sec) -> None:
    """Delays are never load-bearing: every assertion holds at all-zero."""
    _reset_rows(spike_pg)
    results, observed = _race_committers(spike_pg, agents=["z-a", "z-b"], delays=(0.0, 0.0))
    _assert_exactly_one_winner(spike_pg, results)
    _signal_lock_wait_or_warn(observed, results, baseline_sec)


def test_race_fence_zombie_vs_fresh_peer(spike_pg) -> None:
    """The fence cross-process: a reclaimed-generation committer races a fresh
    peer. With the version unmoved the zombie sees stale_read_generation; once
    the peer's commit moves it, version_mismatch — the shipped precedence pin."""
    _reset_rows(spike_pg)
    with _connect(spike_pg, autocommit=True) as conn:
        _seed_zombie(conn, "zombie")  # captured generation 0 at its acquire
        with conn.cursor() as cur:
            cur.execute(BUMP_OWNER_GENERATION_SQL, (_ARTIFACT,))  # the reclaim supersedes it

    results, _observed = _race_committers(spike_pg, agents=["zombie", "fresh"], delays=(0.0, 0.0))
    _fail_inconclusive_on_unknown(results)
    zombie, fresh = results[0], results[1]

    # The fresh peer has NO read_generation — admit-on-absent, cross-process:
    # it must never be fenced. It wins unless the zombie somehow won first,
    # and the zombie can never win at a superseded generation.
    assert zombie["outcome"] in (OUTCOME_STALE_READ_GENERATION, OUTCOME_VERSION_MISMATCH), results
    assert fresh["outcome"] == OUTCOME_WIN, results
    # Reason correlates with whether the version had moved at arbitration time:
    # stale_read_generation is observable EXACTLY when the version is unmoved.
    if zombie["outcome"] == OUTCOME_STALE_READ_GENERATION:
        assert zombie["current_version"] == 1, results
    else:
        assert zombie["current_version"] == 2, results
    # Deterministic half of the pin: after the peer's commit, the same zombie
    # retrying its stale comparand is denied by the VERSION leg first.
    with _connect(spike_pg, autocommit=True) as conn:
        outcome, current = _arbitrate(conn, agent="zombie", expected_version=1)
    assert (outcome, current) == (OUTCOME_VERSION_MISMATCH, 2)


def test_race_pessimistic_holder_denies_optimistic_committers(spike_pg) -> None:
    """A pessimistic EXCLUSIVE holder blocks every optimistic committer with
    other_holder in the same atomic step: zero wins, version unmoved, no trace."""
    _reset_rows(spike_pg)
    with _connect(spike_pg, autocommit=True) as conn:
        _grant(conn, "holder", "EXCLUSIVE")

    results, _observed = _race_committers(spike_pg, agents=["opt-a", "opt-b"], delays=(0.0, 0.0))
    _fail_inconclusive_on_unknown(results)
    assert [r["outcome"] for r in results] == [OUTCOME_OTHER_HOLDER, OUTCOME_OTHER_HOLDER], results

    with _connect(spike_pg, autocommit=True) as conn:
        artifact, states = _snapshot(conn)
    assert artifact == (1, 0, None, None), "a denied committer left a trace"
    assert states == [("holder", "EXCLUSIVE", 0)]


def test_race_phantom_grant_insert_vs_committer(spike_pg) -> None:
    """A mid-race grant transition INSERTs a NEW agent_states row — the
    phantom case only the anchor lock chain forces into view. The newcomer
    ends the only holder either way: if the committer reaches the anchor
    first it wins and ends SHARED, so the grant lands after it; if the grant
    lands first, the committer's fresh grant-leg read sees it."""
    _reset_rows(spike_pg)
    harness = ProcessRaceHarness(timeout_sec=60.0)
    result = harness.race(
        [
            ContenderSpec(_u3_grant_transition_contender, args=(spike_pg, "newcomer", "EXCLUSIVE")),
            ContenderSpec(
                _u3_arbitrate_contender,
                args=(spike_pg, "committer", "payload-committer", f"{_U3_APP_PREFIX}-0"),
            ),
        ]
    )
    _raise_contender_errors(result)
    newcomer = result.outcomes[0].value
    committer = result.outcomes[1].value
    _fail_inconclusive_on_unknown([committer])

    with _connect(spike_pg, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(READ_ARTIFACT_SQL, (_ARTIFACT,))
            version, _generation, content_hash, _token = cur.fetchone()
            cur.execute(READ_AGENT_STATES_SQL, (_ARTIFACT,))
            states = {agent: state for agent, state, _g in cur.fetchall()}
    observed = (committer, newcomer, version, content_hash, states)
    if committer["outcome"] == OUTCOME_WIN:
        # The committer beat the insert through the anchor chain and ended
        # SHARED, a reader; the newcomer's grant then took the artifact.
        assert (version, content_hash) == (2, "payload-committer"), observed
        assert newcomer["outcome"] == OUTCOME_WIN, observed
        assert states == {"committer": "SHARED", "newcomer": "EXCLUSIVE"}, observed
    elif committer["outcome"] == OUTCOME_OTHER_HOLDER:
        # The insert committed first; the committer's fresh grant-leg read saw it.
        assert (version, content_hash) == (1, None), observed
        assert newcomer["outcome"] == OUTCOME_WIN, observed
        assert states == {"newcomer": "EXCLUSIVE"}, observed
    else:
        pytest.fail(f"the racing committer must resolve to a typed outcome, got {committer}")


def test_statement_timeout_mid_function_is_a_safe_no_effect(spike_pg) -> None:
    """KTD5/R10: a statement_timeout that fires INSIDE the function (blocked on
    the anchor lock) cancels the WHOLE statement — no partial application, not
    even the anchor bump. Distinguishable from an unknown outcome by SQLSTATE
    57014 (query_canceled), which the findings report records as the
    timeout-vs-indeterminate distinction."""
    import psycopg  # noqa: PLC0415

    _reset_rows(spike_pg)
    blocker = _connect(spike_pg, autocommit=False)
    try:
        with blocker.cursor() as cur:
            cur.execute(GRANT_TRANSITION_SQL, (_ARTIFACT, "blocker", "EXCLUSIVE"))  # anchor lock held
            assert cur.fetchone() == (OUTCOME_WIN,)
        with _connect(spike_pg, autocommit=True, statement_timeout_ms=300) as victim:
            with pytest.raises(psycopg.errors.QueryCanceled):
                _arbitrate(victim, agent="victim", expected_version=1)
    finally:
        blocker.rollback()
        blocker.close()

    with _connect(spike_pg, autocommit=True) as conn:
        artifact, states = _snapshot(conn)
        anchor = _anchor_count(conn)
    assert artifact == (1, 0, None, None), "a cancelled arbitration mutated the artifact"
    assert states == [], "a cancelled arbitration left a grant behind"
    assert anchor == 0, "the whole statement must roll back — anchor bump included"


def test_statement_timeout_after_anchor_bump_rolls_back_whole_statement(spike_pg) -> None:
    """Round-2 review finding: the sibling test above blocks the victim at its
    FIRST statement (the anchor), so its anchor-rollback claim is vacuously
    true. Here the blocker holds a raw row lock on a seeded EXCLUSIVE peer's
    agent_states row WITHOUT touching the anchor, so the victim EXECUTES its
    anchor bump, passes the CAS, and blocks at the grant leg's FOR UPDATE —
    the cancel then has a real intra-function write to roll back."""
    import psycopg  # noqa: PLC0415

    _reset_rows(spike_pg)
    with _connect(spike_pg, autocommit=True) as seed_conn:
        _grant(seed_conn, "holder", "EXCLUSIVE")
        anchor_before = _anchor_count(seed_conn)
        before = _snapshot(seed_conn)

    blocker = _connect(spike_pg, autocommit=False)
    try:
        with blocker.cursor() as cur:
            # Deliberately OUTSIDE the anchor chain: the lock must not stop
            # the victim's anchor bump, only its grant-leg FOR UPDATE.
            cur.execute(LOCK_AGENT_STATE_ROW_SQL, (_ARTIFACT, "holder"))
        with _connect(spike_pg, autocommit=True, statement_timeout_ms=300) as victim:
            with pytest.raises(psycopg.errors.QueryCanceled):
                _arbitrate(victim, agent="victim", expected_version=1)
    finally:
        blocker.rollback()
        blocker.close()

    with _connect(spike_pg, autocommit=True) as conn:
        assert _snapshot(conn) == before, "a cancelled arbitration mutated the decided rows"
        assert _anchor_count(conn) == anchor_before, (
            "the whole statement must roll back — the EXECUTED anchor bump included"
        )


def test_paired_contrast_function_denies_under_forced_interleaving(spike_pg) -> None:
    """U2's core contrast: the SAME commit-across-a-blocked-peer shape that the
    naive statement ADMITTED is DENIED by the function. Each arm blocks at its
    own construction's serialization point (the naive arm on the artifact row,
    the function at its first anchor write — the naive arm's absence from the
    anchor chain IS its defect); in both, the blocked statement is provably
    in-flight across the peer's EXCLUSIVE grant commit. This test also carries
    R9's deterministic lock-wait observation for the suite."""
    inconclusive: list[str] = []
    for _attempt in range(_FORCED_INTERLEAVING_ATTEMPTS):
        _reset_rows(spike_pg)
        harness = ProcessRaceHarness(timeout_sec=60.0)
        result = harness.race(
            [
                ContenderSpec(_u3_grant_locker_contender, args=(spike_pg, _AGENT_A, "EXCLUSIVE")),
                ContenderSpec(_u3_function_contender, args=(spike_pg, _AGENT_B)),
            ]
        )
        _raise_contender_errors(result)
        locker = result.outcomes[0].value
        fn_arm = result.outcomes[1].value

        if fn_arm.get("outcome") == _OUTCOME_UNKNOWN:
            inconclusive.append(f"driver error {fn_arm['error_type']} (unknown outcome)")
            continue
        if not locker["observed_blocked"]:
            inconclusive.append("function backend never observed in a Lock wait")
            continue

        # The forcing held: the function was blocked across the grant commit,
        # its post-wait statements took fresh snapshots, and the grant leg saw
        # the committed EXCLUSIVE — the deny the naive construction cannot make.
        assert fn_arm["outcome"] == OUTCOME_OTHER_HOLDER, fn_arm
        with _connect(spike_pg, autocommit=True) as conn:
            artifact, states = _snapshot(conn)
        assert artifact == (1, 0, None, None), "the denied function arm left a trace"
        assert states == [(_AGENT_A, "EXCLUSIVE", 0)]
        return
    pytest.fail(
        "INCONCLUSIVE: the forced interleaving could not be established in "
        f"{_FORCED_INTERLEAVING_ATTEMPTS} attempts ({'; '.join(inconclusive)}). Rerun the spike."
    )


def test_forced_fence_zombie_deterministically_sees_stale_read_generation(spike_pg) -> None:
    """Round-2 review finding: the free zombie-vs-fresh race certifies the
    fence leg cross-process only when the zombie happens to arbitrate first.
    This variant FORCES it: a non-holder SHARED transition holds the anchor
    lock (creating no M/E holder and moving no version), the zombie provably
    blocks at its anchor bump, the locker commits, and the zombie's post-wait
    ladder must land on the fence leg — stale_read_generation,
    deterministically."""
    inconclusive: list[str] = []
    for _attempt in range(_FORCED_INTERLEAVING_ATTEMPTS):
        _reset_rows(spike_pg)
        with _connect(spike_pg, autocommit=True) as conn:
            _seed_zombie(conn, "zombie")  # captured generation 0 at its acquire
            with conn.cursor() as cur:
                cur.execute(BUMP_OWNER_GENERATION_SQL, (_ARTIFACT,))  # the reclaim supersedes it
        harness = ProcessRaceHarness(timeout_sec=60.0)
        result = harness.race(
            [
                ContenderSpec(_u3_grant_locker_contender, args=(spike_pg, "bystander", "SHARED")),
                ContenderSpec(_u3_function_contender, args=(spike_pg, "zombie")),
            ]
        )
        _raise_contender_errors(result)
        locker = result.outcomes[0].value
        fn_arm = result.outcomes[1].value

        if fn_arm.get("outcome") == _OUTCOME_UNKNOWN:
            inconclusive.append(f"driver error {fn_arm['error_type']} (unknown outcome)")
            continue
        if not locker["observed_blocked"]:
            inconclusive.append("zombie backend never observed in a Lock wait")
            continue

        # The forcing held: the zombie was blocked across the SHARED commit,
        # its fresh post-wait reads saw version unmoved and no M/E peer, so
        # only the fence can (and must) deny it.
        assert fn_arm["outcome"] == OUTCOME_STALE_READ_GENERATION, fn_arm
        with _connect(spike_pg, autocommit=True) as conn:
            artifact, _states = _snapshot(conn)
        assert artifact == (1, 1, None, None), "the fenced zombie left a trace"
        return
    pytest.fail(
        "INCONCLUSIVE: the forced fence interleaving could not be established in "
        f"{_FORCED_INTERLEAVING_ATTEMPTS} attempts ({'; '.join(inconclusive)}). Rerun the spike."
    )


def _call_in_savepoint(conn, statement: str) -> tuple[str, int]:
    """One arbitration call by the teeth check's writer, at version 1, inside a
    savepoint that is rolled back so the next call sees the same rows."""
    with conn.cursor() as cur:
        cur.execute("SAVEPOINT teeth")
        cur.execute(statement, (_ARTIFACT, "writer", 1, "teeth-c", "teeth-t"))
        outcome = cur.fetchone()
        cur.execute("ROLLBACK TO SAVEPOINT teeth")
        return outcome


def test_mutant_without_grant_leg_admits_what_the_real_function_denies(spike_pg) -> None:
    """The teeth check, as a 2x2: the real function and the same function with
    its grant leg stripped, each with the one-writer index present and then
    dropped. The real function denies from its grant leg alone and the mutant
    admits, whether or not the index is there: a winning commit adds no
    writer, so the index never sees it. A spike that cannot fail proves
    nothing; this proves it can.

    Everything from the mutant's CREATE on runs on one connection in one
    transaction that is rolled back, and each call in a savepoint that is
    rolled back, so every call sees the seeded rows and the index, the rows
    and the absence of the mutant all come back."""
    _reset_rows(spike_pg)
    with _connect(spike_pg, autocommit=True) as seed:
        _grant(seed, "holder", "EXCLUSIVE")
        before = _snapshot(seed)

    conn = _connect(spike_pg, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(build_mutant_arbitration_ddl())
        with_index = (_call_in_savepoint(conn, ARBITRATE_SQL), _call_in_savepoint(conn, MUTANT_ARBITRATE_SQL))
        with conn.cursor() as cur:
            cur.execute(DROP_ONE_WRITER_INDEX_SQL)
        without_index = (_call_in_savepoint(conn, ARBITRATE_SQL), _call_in_savepoint(conn, MUTANT_ARBITRATE_SQL))
    finally:
        conn.rollback()
        conn.close()

    assert with_index == ((OUTCOME_OTHER_HOLDER, 1), (OUTCOME_WIN, 2)), (
        "the grant-leg mutant should have admitted; if it denies too, the "
        "other_holder scenarios are not exercising the grant leg"
    )
    assert without_index == with_index
    with _connect(spike_pg, autocommit=True) as check, check.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM pg_indexes WHERE schemaname = %s AND indexname = 'agent_states_one_me_holder'",
            (SPIKE_SCHEMA,),
        )
        assert cur.fetchone() == (1,), "the rollback did not restore the one-writer index"
        cur.execute(
            "SELECT count(*) FROM pg_proc WHERE proname = %s AND pronamespace = %s::regnamespace",
            (MUTANT_FN_NAME, SPIKE_SCHEMA),
        )
        assert cur.fetchone() == (0,), "the mutant function outlived the teeth check"
        assert _snapshot(check) == before
