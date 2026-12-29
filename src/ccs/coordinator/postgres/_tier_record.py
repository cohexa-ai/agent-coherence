# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the binding declares about itself: how the store decides a commit, the
setup in which that was checked, and what was not checked. A test compares
every field with a literal, so a change here is made on purpose."""

from __future__ import annotations

from ccs.coordinator.backend_contract import BackendTierRecord, Exemption, SessionBounds, ThroughputBudget, Tier
from ccs.coordinator.postgres._vocab import (
    OUTCOME_CORRUPTION,
    OUTCOME_OTHER_HOLDER,
    OUTCOME_STALE_READ_GENERATION,
    OUTCOME_VERSION_MISMATCH,
)
from ccs.coordinator.postgres._wire import PostgresRegistryConfig, _tcp_bounds
from ccs.core.substrate import DurabilityRegime

# A coordinator changes none of the bounds, so the configuration's defaults are
# what it sends. The store named here is never opened.
_DEFAULTS = PostgresRegistryConfig(dsn="", schema="ccs", tenant="ccs")

_SESSION = SessionBounds(
    lock_timeout_ms=_DEFAULTS.lock_timeout_ms,
    statement_timeout_ms=_DEFAULTS.statement_timeout_ms,
    connect_timeout_s=_DEFAULTS.connect_timeout_s,
    tcp=tuple(_tcp_bounds(_DEFAULTS).items()),
    needs_direct_connection=True,
)

_THROUGHPUT = ThroughputBudget(
    non_goal=(
        "Commits to one artifact are decided one at a time, each taking its turn on one row in the store. More "
        "writers or coordinators add refused commits, not commits in parallel."
    ),
    writers=10,
    offered_cycles_per_s=(10, 100),
    cycle_p50_ms=6,
    cycle_p99_ms=(47, 127),
    full_speed_writers=(4, 8, 32, 90),
    full_speed_cycles_per_s=(650, 830),
    full_speed_wins_per_s=((1, 206), (10, 40), (90, 7.5)),
    neighbour_p99_ms=(53, 90),
    provisional=True,
    conditions=(
        "2026-11-22, one PostgreSQL 16.16 server with no standby, on a loaded laptop's virtual machine with 4 CPUs",
        "pgbench inside the server's own container: no network, no coordinator, no lock timeout, and not through "
        "this registry",
        "an earlier commit function; a win also released the grant and added one to a counter",
        "at an offered rate, a cycle's time may count from when it was due and not from when it started",
        "at full speed 1 writer reached 206 cycles a second, 2 reached 459 and 10 reached 494",
        "2 writers won 287 a second at full speed, and had a p99 of 176 ms at 10 cycles a second",
        "the other artifact had 2 writers at 10 cycles a second in all, and 90 writers were beside it",
        "20 seconds a run, and 24 for the 90 writers beside the other artifact, which gave the highest rate; each "
        "p99 rests on 187 to 1983 cycles; one writer's run gave 206 once and 103 once",
    ),
)

_EXEMPTIONS = (
    Exemption(
        "a commit under a write grant, as one step",
        "It is several calls: one writes the new version, others end the readers' copies, and the last marks its "
        "writer. The first refuses a writer whose claim is out of date or whose row is INVALID, admits one left "
        "with a read copy or with no row, and compares no version. If a later call is refused or its answer is "
        "lost, the version has moved. The coordinator tells its clients that the write may have landed; the "
        "registry's own error speaks only for the call that failed.",
    ),
    Exemption(
        "session leases",
        "When a session was last heard from is kept in the coordinator's memory. The store keeps its owner, its "
        "start and its pins.",
    ),
    Exemption(
        "coordinator_epoch as a rising number",
        "It is the store's id, read when a connection opens. A store provisioned again gets another id, and ids "
        "have no order.",
    ),
    Exemption(
        "more than one coordinator on a tenant",
        "Not supported. Each call is decided in the store, and what a coordinator does in several calls is not. "
        "The next two entries are cases a test records; there are others.",
    ),
    Exemption(
        "two coordinators on one tenant, each asked for a free file",
        "The holder check and the grant are separate calls, so both can admit a writer. The store keeps the later "
        "grant and refuses the other writer's commit.",
    ),
    Exemption(
        "two coordinators on one tenant, one of them handing a file off",
        "The giver check and the grant are separate calls, so the giver can be admitted after its handoff. Neither "
        "side can commit until that grant or the handoff ends.",
    ),
    Exemption(
        "another server version",
        "The tests run on the version named here only, and the bind does not check the server's.",
    ),
    Exemption(
        "a second database server",
        "The tests run one. Nothing is checked while a server is replaced by another. The bind does not check that "
        "the server it reached takes writes, so a read could be answered by a standby that is behind.",
    ),
    Exemption(
        "a crash of the server's operating system",
        "Not tested. What a commit survives rests on the settings named here, and nothing holds the server to them. "
        "The bind reads fsync and synchronous_commit, not full_page_writes, refuses none, and warns only when fsync "
        "is off. A commit follows the synchronous_commit of its session, which the server can set to off for a role "
        "or a database.",
    ),
    Exemption(
        "a commit that is cut off",
        "Whether its result can be read before it is durable was not measured, for any of the ways named here.",
    ),
    Exemption(
        "a pooler in front of the server",
        "Not tested. The bind refuses one that drops the timeouts, and does not notice one that moves a session "
        "to another server connection.",
    ),
    Exemption(
        "a link that stops answering",
        "The settings are checked, and no test cuts a live link. tcp_user_timeout works on Linux only.",
    ),
)

POSTGRES_TIER_RECORD = BackendTierRecord(
    tier=Tier.TIER_1,
    engine="PostgreSQL",
    engine_version="17.12",
    isolation_level="READ COMMITTED",
    locking_discipline=(
        "A commit, and every change of an agent's state on an artifact, first writes the artifact's anchor row and "
        "reads what it decides on in later statements, so such calls on one artifact go one at a time. One of them "
        "locks before it writes: commit_cas_if_basis locks the anchors of its target and its basis, in the order of "
        "their ids, compares, and then commits as commit_cas does. No advisory lock orders a commit or a change of "
        "an agent's state. The store does use them for other calls: to register, resolve or remove a name, to "
        "capture or release a session, for one agent's notices, and for an upgrade of the schema."
    ),
    granularity=(
        "One artifact of one tenant. A commit that names the version it read decides the artifact's version, its "
        "one writer and its owner generation together, and a refused one moves none of them. commit_all decides "
        "each of its artifacts so, and lands all or none."
    ),
    leg_order=(OUTCOME_CORRUPTION, OUTCOME_VERSION_MISMATCH, OUTCOME_OTHER_HOLDER, OUTCOME_STALE_READ_GENERATION),
    holder_check="predicate",
    holder_check_limit=None,
    holder_key=(
        "The artifact's agent rows in a writing state, other than the caller's, read after the anchor is written. "
        "The unique one-writer index is built on the same states, so at most one row matches."
    ),
    time_regime="clock_authoritative",
    caller_timed=(
        "effect records",
        "session creation",
        "transfer records",
        "checkpoints",
        "preemption notices",
        "foreign-write detection",
    ),
    server_nodes_tested=1,
    durability_regime=DurabilityRegime.OS_CRASH,
    durability_facts=("fsync=on", "synchronous_commit=on", "full_page_writes=on"),
    post_state_visible_before_durable=(
        ("pg_cancel_backend", None),
        ("pg_terminate_backend, or a client that disconnects", None),
        ("statement_timeout or lock_timeout", None),
        ("a restart of the server", None),
    ),
    session=_SESSION,
    throughput=_THROUGHPUT,
    exemptions=_EXEMPTIONS,
)
