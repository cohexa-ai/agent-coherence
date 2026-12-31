# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Race-safe lazy spawn, idle shutdown, and background sweep for the
Claude Code coordinator HTTP server (Unit 5 per the v0.1 plan).

The plugin's hook scripts call :func:`connect_or_spawn` on every hook
event. The first call from any session in a workspace lazily spawns the
coordinator process; subsequent calls (from the same or other sessions)
read the existing port file and skip spawn.

Key correctness properties:
- **Single binder per workspace.** `fcntl.flock(server.pid, LOCK_EX|LOCK_NB)`
  ensures exactly one process at a time owns the coordinator. POSIX-only;
  Windows fallback (KTD-5) is deferred to v0.1.1.
- **No port-file TOCTOU.** The holder binds the ``ThreadingHTTPServer``
  FIRST (port=0 lets the OS pick), reads ``server.server_port``, writes
  ``<pid>\\n<port>\\n`` to ``server.pid``, fsyncs, THEN starts the serving
  loop and the sweep thread. Losers' bounded retry reads the port once
  it appears. Before binding, the holder empties the lines a binder that
  exited without stopping left behind, so a loser that reads after the
  clear polls instead of joining that dead port.
- **Race-safe idle shutdown.** Shutdown rewrites the port file to drop
  the port line BEFORE releasing the flock, so a concurrent
  :func:`ensure_coordinator` that acquires the flock right after release
  sees a port-less file and re-spawns cleanly instead of returning a
  dead port.
"""

from __future__ import annotations

import errno
import io
import logging
import os
import random
import socket
import stat
import sys
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from functools import partial
from pathlib import Path
from uuid import UUID

from ccs.adapters.claude_code.auth import is_loopback_host
from ccs.adapters.claude_code.coordinator_pin import (
    exit_evidence,
    pid_is_alive,
    read_pid_lines,
)
from ccs.adapters.claude_code.coordinator_server import (
    HANDLER_TIMEOUT_SEC,
    IN_FLIGHT_DRAIN_TIMEOUT_SEC,
    CoordinatorHTTPServer,
)
from ccs.adapters.claude_code.server_tls import TlsServerConfig
from ccs.adapters.claude_code.service_mark import runs_as_service, why_none_is_started, write_service_mark
from ccs.adapters.claude_code.state_dir import check_coherence_dir, entry_link_refused
from ccs.coordinator.backend_selection import POSTGRES_BACKEND, REGISTRY_URL_ENV, selected_backend_kind
from ccs.coordinator.liveness_clock import liveness_now
from ccs.coordinator.registry_protocol import LivenessThresholds, is_store_threshold
from ccs.coordinator.sqlite_registry import SCHEMA_USER_VERSION, open_waiting_out_a_holder
from ccs.core.exceptions import BIND_CAUSE_CONFIG, BackendBindRefused, TlsConfigError

logger = logging.getLogger(__name__)


# L3 observability (companion to the deferred budget retune): the spawn-or-join
# loop can exhaust its retry/inode budget under a cold-start thundering herd and
# return -1, degrading the caller. Each exhaustion already logs a warning, but a
# per-process, per-reason aggregate lets an operator measure how often — and
# why — without grepping logs (the real-world p99 data the port_file_retry
# budget comment is waiting for before any deterministic retune). Telemetry
# only; never changes control flow. Per-reason (not one total) so herd
# exhaustion ("inode_budget"/"retry_budget") stays distinguishable from the
# dying-coordinator probe failure ("loser_probe_failed") — a different failure
# mode that would otherwise pollute the retune signal.
_EXHAUSTION_LOCK = threading.Lock()
_spawn_join_exhaustion_by_reason: dict[str, int] = {}


def _record_spawn_join_exhaustion(reason: str) -> None:
    """Increment the process-lifetime exhaustion counter for ``reason`` (one of
    ``"inode_budget"``, ``"retry_budget"``, ``"loser_probe_failed"``)."""
    with _EXHAUSTION_LOCK:
        _spawn_join_exhaustion_by_reason[reason] = (
            _spawn_join_exhaustion_by_reason.get(reason, 0) + 1
        )


def get_spawn_join_exhaustion_total() -> int:
    """Process-lifetime count of spawn/join exhaustion -1 degrades (all reasons).

    Surfaces the otherwise-invisible loser-degrade path (L3). Use
    :func:`get_spawn_join_exhaustion_by_reason` to separate herd exhaustion
    (``inode_budget``/``retry_budget``) from the dying-coordinator probe failure
    (``loser_probe_failed``)."""
    with _EXHAUSTION_LOCK:
        return sum(_spawn_join_exhaustion_by_reason.values())


def get_spawn_join_exhaustion_by_reason() -> dict[str, int]:
    """Per-reason snapshot of the spawn/join exhaustion counter (L3)."""
    with _EXHAUSTION_LOCK:
        return dict(_spawn_join_exhaustion_by_reason)


def _reset_spawn_join_exhaustion() -> None:  # pragma: no cover - test hook
    """Test-only: clear the counter so tests don't see cross-test bleed."""
    with _EXHAUSTION_LOCK:
        _spawn_join_exhaustion_by_reason.clear()


def _reset_exhaustion_lock_in_child() -> None:
    # A fork while another thread is counting an exhaustion copies this lock
    # held, and no thread in the child will ever release it: the child's next
    # exhaustion (a post-fork re-attach can reach one) or counter read would
    # block forever. Each count is a single dict store, so the child keeps them.
    global _EXHAUSTION_LOCK
    _EXHAUSTION_LOCK = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_exhaustion_lock_in_child)


# G8 fix (subagent finding #8): fcntl is POSIX-only. On Windows, import-time
# failure would crash hook handlers with a stack trace on every hook event.
# Guard the import and provide a stub that degrades gracefully — hook handlers
# already treat -1 as "no coordinator available" and no-op.
try:
    import fcntl  # type: ignore[import-not-found]
    _FCNTL_AVAILABLE = True
except ImportError:  # pragma: no cover — exercised only on Windows
    fcntl = None  # type: ignore[assignment]
    _FCNTL_AVAILABLE = False
    logger.warning(
        "fcntl not available (platform=%s); agent-coherence coordinator is disabled. "
        "Use WSL2 on Windows. Native Windows support tracked in v0.1.1.",
        sys.platform,
    )


# ----------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------


@dataclass(frozen=True)
class LifecycleConfig:
    """Tunables for the spawn / sweep / shutdown loops.

    Defaults are chosen for a single-developer interactive session on
    macOS; the 10-process race test in :mod:`test_claude_code_lifecycle`
    measures real cold-start p99 and confirms the port-file retry budget
    covers it.
    """

    #: Wall-clock seconds without an authenticated request before the
    #: coordinator self-stops.
    #: 0 disables idle shutdown (tests, long-running benchmarks).
    idle_shutdown_sec: float = 900.0

    #: How often the idle-shutdown watcher ticks, and the longest wait between
    #: two sweeps: each wait is a new draw from the upper half of this. 0
    #: disables the sweep entirely, which a coordinator on Postgres refuses to
    #: start with.
    sweep_interval_sec: float = 5.0

    #: F2 hardening — orphan preemption notices older than this are
    #: evicted by the sweep. 30 min default: long enough for a model to
    #: pause and come back, short enough to bound state on a dead session.
    notice_evict_max_age_sec: float = 1800.0

    #: #185 — transfer records that are no longer live (declined,
    #: withdrawn, or past a version move) are evicted by the sweep once older
    #: than this. One day: a giver left idle overnight still learns how its
    #: handoff ended on its next touch. A live record is never evicted.
    transfer_record_evict_max_age_sec: float = 86_400.0

    #: Loser's bounded retry when reading the port file. Bumped from 30 to
    #: 60 (G9) so a 30-process thundering herd with cold Python imports
    #: and SQLite WAL setup has time to settle before losers degrade.
    #: Full mitigation requires measuring real-world p99 cold-start —
    #: deferred to v0.1.1 (docs/known-issues).
    port_file_retry_attempts: int = 60
    port_file_retry_interval_sec: float = 0.050  # × 60 = 3000ms budget

    #: Hook handler's TCP connect retry before falling back to spawn.
    connect_retry_attempts: int = 3
    connect_retry_interval_sec: float = 0.100

    #: G2 fix — the spawn-side self-probe budget is independent and much
    #: larger because the spawning process knows it just bound the socket
    #: and can afford to wait for serve_forever to reach accept(). Cold
    #: start can take well over 300ms on a slow disk.
    spawn_self_probe_attempts: int = 50  # × 100ms = 5000ms budget
    spawn_self_probe_interval_sec: float = 0.100

    #: Grant-timeout sweep thresholds: the sweep's safety net for genuinely
    #: orphaned grants, passed to it directly (CrashRecoveryConfig plays no
    #: part here). Generous so a thinking session is never reclaimed under
    #: interactive load. #187: the coordinator reports them on ``/status``
    #: only while a sweep enforces them (:func:`_published_sweep_thresholds`).
    #: Below 1, no sweep ends anything: a coordinator on Postgres refuses to
    #: start, as it does for ``transient_timeout_sec``.
    grant_heartbeat_timeout_sec: int = 600
    grant_max_hold_sec: int = 1800

    #: Transient-state timeout (fail-safe for unfinished M↔E protocol steps).
    transient_timeout_sec: int = 60

    #: KTD-H — Unit 5 L1: cap on inode re-opens during one ``ensure_coordinator``
    #: call. Each external ``rm -rf .coherence/ && recreate`` consumes one
    #: revalidation. Churn beyond this budget indicates a runaway external
    #: process; the coordinator returns -1 and lets the hook degrade.
    inode_revalidation_budget: int = 5

    #: #453 — how long a start that won the workspace lock waits for another
    #: read-write handle to close the store before it raises
    #: :class:`~ccs.coordinator.sqlite_registry.StoreHeldError`. A stop that
    #: meets a shutdown already draining returns at once, so the lock can
    #: come free while the old coordinator closes with the store open: its
    #: drain, then its watchdog's wait for a handler still running. Longer
    #: than both, so a start waits it out.
    store_holder_wait_sec: float = IN_FLIGHT_DRAIN_TIMEOUT_SEC + HANDLER_TIMEOUT_SEC + 1.0


_DEFAULT_CONFIG = LifecycleConfig()


# ----------------------------------------------------------------------
# Public API: spawn / connect / shutdown
# ----------------------------------------------------------------------


class SpawnOutcome(str, Enum):
    """What one :func:`ensure_coordinator_handle` call did (#348).

    A ``str`` Enum like the rest of the package: a host may compare the
    outcome to its string, so each value is a public name.
    """

    #: This call took the flock and bound the coordinator.
    BOUND = "bound"
    #: This process bound the coordinator earlier (another thread, or an
    #: earlier call) and this call joined it.
    JOINED_SAME_PROCESS = "joined_same_process"
    #: Another process bound the coordinator this call joined. A child
    #: forked after its parent bound one reports the parent's this way.
    JOINED_OTHER_PROCESS = "joined_other_process"


@dataclass(frozen=True)
class CoordinatorHandle:
    """The answer of one :func:`ensure_coordinator_handle` call (#348).

    It records what the call did, not whether the coordinator still runs:
    idle shutdown can stop a BOUND coordinator later, and a joined one
    stops whenever its binder stops it.
    """

    port: int
    outcome: SpawnOutcome
    #: ``os.getpid()`` for BOUND and for same-process joins; the pid the pid
    #: file names for other-process joins; None when that line is unparsable.
    binder_pid: int | None

    @property
    def spawned_by_this_call(self) -> bool:
        """Whether this call bound the coordinator (outcome BOUND)."""
        return self.outcome is SpawnOutcome.BOUND


def ensure_coordinator_handle(
    coordinator_root: Path,
    *,
    config: LifecycleConfig | None = None,
    bind_host: str = "127.0.0.1",
    tls: TlsServerConfig | None = None,
    as_service: bool = False,
) -> CoordinatorHandle | None:
    """Lazy-spawn entry point that also says what the call did (#348).

    Acquires the fcntl exclusive lock on ``<root>/.coherence/server.pid``.
    If acquired, binds the HTTP server, writes the port file, starts
    serving in a daemon thread, and starts the sweep + idle-shutdown
    threads. If not acquired, reads the existing port file (with bounded
    retry for the brief window where the holder hasn't written it yet).

    Returns a :class:`CoordinatorHandle` whose ``outcome`` is:

    ==========================  ===============================================
    outcome                     the call ...
    ==========================  ===============================================
    ``BOUND``                   took the flock and bound the coordinator
    ``JOINED_SAME_PROCESS``     joined one this process bound earlier, from
                                another thread or an earlier call
    ``JOINED_OTHER_PROCESS``    joined one another process bound (a child
                                forked after its parent bound one lands here)
    ==========================  ===============================================

    The branch that returns decides the outcome; nothing is inferred from
    state read before and after the call, which would credit every thread
    of a same-process race with the spawn.

    The handle records the call, not liveness: idle shutdown can stop a
    BOUND coordinator later, and the next call then reports BOUND again.
    A caller whose outcome is not BOUND must not call
    :func:`stop_coordinator`: after a same-process join that stops the
    coordinator another caller in this process started, and after an
    other-process join it returns False and stops nothing.

    ``as_service`` starts the workspace's coordinator as a service: it leaves
    the mark (:mod:`~ccs.adapters.claude_code.service_mark`) that keeps every
    call without ``as_service`` from starting one here from then on. A call
    that joins leaves no mark.

    Returns None (``-1`` from :func:`ensure_coordinator`) where the call can
    neither start nor join a coordinator: no fcntl, an unwritable parent
    repo, a pid file it cannot open, pid-file churn beyond the revalidation
    budget, a join whose retry budget ran out, or a workspace whose service is
    not running.

    Raises when a start fails, after stopping what it started and releasing
    the flock, so no coordinator is left running:

    - :class:`~ccs.core.exceptions.CoherenceDirRefused` before it creates,
      writes, joins or probes anything, when ``.coherence`` is a symlink or
      not a directory, or holds a symlink, FIFO, socket or device directly
      inside it (#498). No retry clears it: a person replaces the link or
      mounts a directory at ``.coherence``.
    - :class:`~ccs.core.exceptions.BackendBindRefused` when it cannot serve
      from the backend the environment selects; its ``cause`` says why. With
      cause ``config``, that includes a start that selects Postgres while
      ``config`` leaves no sweep to end a silent agent's grant: it is refused
      before the coordinator is built, with the pid file as it was. A call
      that joins a running coordinator is not checked.
    - :class:`~ccs.coordinator.sqlite_registry.SchemaVersionError` when the
      store open refuses the store. Its ``reason`` says why; its
      :class:`~ccs.coordinator.sqlite_registry.CrossRuntimeSchemaError`
      subclass marks a Node coordinator's store.
      :func:`~ccs.adapters.claude_code.store_check.check_store` asks before
      a start.
    - :class:`~ccs.coordinator.sqlite_registry.StoreHeldError` when another
      read-write handle (a script, a coordinator in another process) still
      has ``state.db`` open after ``config.store_holder_wait_sec`` (#453).
    - :class:`sqlite3.Error` when SQLite cannot open ``state.db``, such as a
      file that is not a database.
    - :class:`OSError` when ``flock`` fails for a reason other than
      contention, when the bind or a pid-file write fails, or when a new
      hook secret cannot be written, flushed to disk or closed.
    - :class:`ValueError` for a ``bind_host`` the coordinator refuses.
    - :class:`~ccs.core.exceptions.TlsConfigError` for a ``tls`` certificate or
      key it cannot serve with, and, before it creates or joins anything, for
      ``tls`` on a loopback ``bind_host``: a workspace's own clients speak
      plain HTTP to its loopback coordinator. A coordinator that already runs is
      joined as it is, whatever it serves with.
    - :class:`RuntimeError` when the hook secret cannot be read or a thread
      cannot start.

    A ``KeyboardInterrupt`` or ``SystemExit`` during a start gets the same
    cleanup, which can wait out the shutdown drain, and then propagates.
    """
    if tls is not None and is_loopback_host(bind_host):
        raise TlsConfigError(f"a coordinator on loopback serves plain HTTP; give no certificate for {bind_host!r}")
    if not _FCNTL_AVAILABLE:
        return None

    cfg = config or _DEFAULT_CONFIG
    coherence_dir = _ensure_coherence_dir(coordinator_root)
    if coherence_dir is None:
        return None

    # G3 entry short-circuit: if this process already spawned a coordinator
    # for this workspace and it's still healthy, return its port directly.
    # Prevents fd / sweep-thread leaks from accidental re-entrant calls.
    resolved_key = str(coordinator_root.resolve())
    existing = _SPAWNED_REGISTRY.get(resolved_key)
    if existing is not None and not existing.shutdown_done.is_set():
        existing_port = existing.coordinator.port
        if tcp_probe(existing_port, cfg, bind_host=bind_host):
            # #348: a child forked after the bind inherits this entry but
            # not the binder's pid, so it reports its parent's coordinator
            # as another process's, never as one it may stop.
            outcome = (
                SpawnOutcome.JOINED_SAME_PROCESS
                if existing.binder_pid == os.getpid()
                else SpawnOutcome.JOINED_OTHER_PROCESS
            )
            return CoordinatorHandle(existing_port, outcome, existing.binder_pid)
        # Existing entry not actually reachable — fall through to respawn.
        logger.warning(
            "ensure_coordinator: existing entry for %s port=%d not reachable; respawning",
            resolved_key, existing_port,
        )

    pid_file = coherence_dir / "server.pid"
    fd = _open_pidfile(pid_file)
    if fd is None:
        return None

    # Unified spawn-or-join loop (G1 fix per Unit 5 §5.654 — the
    # idle-shutdown-vs-spawn race). On each attempt:
    #   0. KTD-H (Unit 5 L1): revalidate fd's inode against the on-disk
    #      path. If an external process unlinked `.coherence/` and
    #      recreated it mid-retry, our fd points at the orphaned inode
    #      and any flock/write happens invisibly. Re-open and restart
    #      the retry counter on mismatch (bounded by the revalidation
    #      budget to defend against pathological churn).
    #   1. Try to acquire the flock (non-blocking). If acquired, we're
    #      the winner — bind, write port, serve, return.
    #   2. If contended, try to read a valid port from the file. If
    #      present, we're a clean loser — return the holder's port.
    #   3. Otherwise the holder is either mid-bind (will write the port
    #      shortly) OR mid-shutdown (will release the lock shortly).
    #      Sleep one interval and retry both checks.
    #
    # This handles both the cold-start thundering herd (holder is
    # mid-bind; port appears) and the idle-shutdown race (holder is
    # mid-shutdown; flock releases) without baking in an order, plus
    # the rm -rf race that KTD-H closes.
    revalidations_remaining = cfg.inode_revalidation_budget
    attempt = 0
    while attempt < cfg.port_file_retry_attempts:
        # KTD-H: per-iteration inode revalidation. Cheap (~50μs) — st_dev
        # + st_ino comparison detects unlink-and-recreate races before the
        # flock attempt commits us to an orphan.
        if not _inode_matches(fd, pid_file):
            if revalidations_remaining <= 0:
                logger.warning(
                    "ensure_coordinator: inode revalidation budget exhausted "
                    "(%d revalidations); external churn on .coherence/ — giving up",
                    cfg.inode_revalidation_budget,
                )
                _record_spawn_join_exhaustion("inode_budget")  # L3 observability
                _close_quiet(fd)
                return None
            revalidations_remaining -= 1
            logger.info(
                "ensure_coordinator: server.pid inode mismatch (rm -rf race?); "
                "re-opening (%d revalidations remaining)",
                revalidations_remaining,
            )
            _close_quiet(fd)
            # Re-create the .coherence dir in case the rm -rf removed it too.
            new_coherence_dir = _ensure_coherence_dir(coordinator_root)
            if new_coherence_dir is None:
                return None
            coherence_dir = new_coherence_dir
            pid_file = coherence_dir / "server.pid"
            new_fd = _open_pidfile(pid_file)
            if new_fd is None:
                return None
            fd = new_fd
            attempt = 0  # KTD-H: restart the retry counter on re-open
            continue

        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EWOULDBLOCK, errno.EACCES, errno.EAGAIN):
                _close_quiet(fd)
                raise
            # Contended — try to read the port. #348: pid and port come from
            # ONE read, so the join is attributed to the pid that wrote the
            # port it returns, not to whichever bind a second read would see.
            binder_pid, port = _read_pidfile(pid_file)
            # #428: a winner that has not yet emptied a dead coordinator's
            # file still shows that coordinator's lines; never join them.
            if port is not None and not _names_an_exited_binder(binder_pid):
                _close_quiet(fd)
                return CoordinatorHandle(
                    port, _classify_join(resolved_key, binder_pid, port), binder_pid
                )
            # Port file empty (holder mid-bind or mid-shutdown). Wait
            # and try the whole loop again — on the next iteration we
            # may either see the port populated OR acquire the released
            # lock ourselves.
            time.sleep(cfg.port_file_retry_interval_sec)
            attempt += 1
            continue
        except BaseException:
            # #488: a signal is delivered as a call returns, so an interrupt
            # here can mean the flock was just taken.
            _release_pidfile(fd)
            raise

        # Winner — we hold the lock. Bind, write port, serve.
        # KTD-H/I/L3 (Unit 5 L3): time the winner path so operators have a
        # signal for cold-start regressions. Telemetry-only — no default
        # behavior change. Surfaced via the coordinator's
        # ``cold_start_duration_ms`` attribute for the future /status
        # endpoint (Unit 8).
        coordinator: CoordinatorHTTPServer | None = None
        entry: _SpawnedEntry | None = None
        bound_marker: tuple[str, int] | None = None
        try:
            # #488: the first call after the flock, inside the try: an interrupt
            # delivered as it returns must reach the cleanup below.
            cold_start_start = time.monotonic()
            # Under the lock, so a client that found the service gone cannot
            # start in its place. Before the pid file is emptied, as below.
            if not as_service and runs_as_service(coordinator_root):
                logger.warning("ensure_coordinator: %s", why_none_is_started(coordinator_root, bind_host))
                _release_pidfile(fd)
                return None
            # Before the pid file is emptied, so a refused start changes nothing.
            _refuse_postgres_without_a_sweep(cfg)
            # #348: a binder that exited without stop_coordinator (SIGTERM,
            # crash, reboot) leaves its '<pid>\n<port>\n' behind. Empty the
            # file before the slow build so a call that loses the flock polls,
            # as on a fresh root, instead of joining a dead port under a dead
            # pid. Empty, not '<pid>\n': if the build raises, a live pid with
            # no port would read as a running coordinator to a pid-file reader.
            # A call that loses the flock between our flock and this clear
            # can still read the old lines; that window is not closed here.
            if not _names_another_runtime(fd):
                os.ftruncate(fd, 0)
            coordinator = _build_waiting_out_a_store_holder(coordinator_root, cfg, bind_host=bind_host, tls=tls)
            port = coordinator.port
            # KTD-H Unit 5 L1: close the construct->write TOCTOU window. The
            # top-of-loop inode check ran BEFORE this construction, which opens
            # state.db (+WAL) and binds the TCP socket (>300ms cold). An external
            # `rm -rf .coherence/ && recreate` landing DURING construction would
            # leave us about to write the port into an ORPHANED server.pid that no
            # concurrent reader can see — losers read the recreated, port-less file
            # and degrade ("spawned a coordinator no one can reach"). Re-validate
            # the inode now, before committing any bytes. On mismatch: tear down
            # the just-bound coordinator to free the socket (shutdown() is safe
            # pre-serve — it skips _server.shutdown when no serve thread exists,
            # then server_close + registry.close), release the flock, and restart
            # the loop; the top-of-loop revalidation re-opens on the fresh inode
            # and consumes one revalidation budget.
            if not _inode_matches(fd, pid_file):
                logger.info(
                    "ensure_coordinator: server.pid inode changed during coordinator "
                    "construction (rm -rf race in the construct->write window); "
                    "tearing down and revalidating"
                )
                coordinator.shutdown()
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                continue
            # #187: before serve_in_thread(), so no request can see the
            # thresholds unset while the sweep below is about to start.
            (
                coordinator.grant_heartbeat_timeout_sec,
                coordinator.grant_max_hold_sec,
            ) = _published_sweep_thresholds(cfg)
            # #348: mark the bind BEFORE the port becomes visible. A thread
            # of this process that lost the flock joins the moment it reads
            # the port, and the registry insert below lands only after that,
            # so a marker written after the pid file could miss such a
            # joiner (see _classify_join).
            bound_marker = (resolved_key, port)
            _BOUND_IN_THIS_PROCESS.add(bound_marker)
            # Not ``entry`` until it is registered: the handler below reads a
            # set ``entry`` as a registered start (#429).
            unregistered = _SpawnedEntry(
                coordinator=coordinator,
                lock_fd=fd,
                coherence_dir=coherence_dir,
                shutdown_lock=threading.Lock(),
                shutdown_done=threading.Event(),
                bound_marker=bound_marker,
            )
            # A stop the coordinator starts itself (prepare-for-migration)
            # runs this same sequence, so it frees the lock too (#510).
            # Installed before the port is published: a request that arrives
            # the moment it is must not stop through shutdown() alone.
            coordinator.install_shutdown_sequence(partial(_shutdown_sequence, unregistered))
            # Before the port is visible, so no client is served in a workspace
            # that is not marked yet; after the build, so a start the store
            # refuses leaves no mark.
            if as_service:
                write_service_mark(coherence_dir)
            _write_pidfile(fd, os.getpid(), port)
            coordinator.serve_in_thread()
            entry = unregistered
            _SPAWNED_REGISTRY[resolved_key] = entry
            _start_background_threads(entry, cfg)
            # G2 fix: self-probe with generous spawn-side budget before
            # returning so the caller is guaranteed a coordinator that
            # is actually accepting. Cold-start (Python interpreter +
            # SQLite WAL rehydration) can take well past the loser-side
            # connect_retry budget.
            probe_ok = _self_probe(port, cfg, bind_host=bind_host)
            cold_start_ms = (time.monotonic() - cold_start_start) * 1000.0
            coordinator.cold_start_duration_ms = cold_start_ms
            if not probe_ok:
                logger.warning(
                    "coordinator bound port=%d but self-probe exhausted after %dms; returning anyway",
                    port,
                    int(cfg.spawn_self_probe_attempts * cfg.spawn_self_probe_interval_sec * 1000),
                )
            logger.info(
                "coordinator spawned: pid=%d port=%d root=%s cold_start=%.1fms",
                os.getpid(), port, coordinator_root, cold_start_ms,
            )
            return CoordinatorHandle(port, SpawnOutcome.BOUND, os.getpid())
        except BaseException:
            # BaseException: a host that survives an interrupt would otherwise
            # keep the flock, and no API could free it (#488).
            if entry is not None:
                _stop_registered_start(entry)
            else:
                _abandon_unregistered_start(fd, coordinator, bound_marker)
            raise

    # Retry budget exhausted without acquiring the lock or seeing a
    # populated port. Operationally this means the holder is wedged
    # between flock-hold and port-write for the full retry budget —
    # which would itself be a bug in this module — OR the holder is
    # mid-shutdown for longer than the retry budget. Either way, return
    # None (-1 from ensure_coordinator) so the caller degrades gracefully.
    _close_quiet(fd)
    logger.warning(
        "ensure_coordinator: %d attempts exhausted without acquiring lock or reading port",
        cfg.port_file_retry_attempts,
    )
    _record_spawn_join_exhaustion("retry_budget")  # L3 observability
    return None


def _build_waiting_out_a_store_holder(
    coordinator_root: Path, cfg: LifecycleConfig, *, bind_host: str, tls: TlsServerConfig | None
) -> CoordinatorHTTPServer:
    """Build the coordinator, waiting up to ``cfg.store_holder_wait_sec`` while
    another read-write handle has the store open (#453).

    The workspace lock can come free before the store does: a stop that meets
    a shutdown already draining returns at once. A holder still there after
    the wait is not closing, and its ``StoreHeldError`` propagates.

    The caller holds the workspace lock for the coordinator's life, and the
    coordinator is told so: a store with no writer lock of its own relies on
    it to probe the workspace disk.
    """
    build = partial(
        CoordinatorHTTPServer,
        coordinator_root,
        port=0,
        bind_host=bind_host,
        on_migrated=partial(_log_store_migration, coordinator_root),
        holds_workspace_lock=True,
        tls=tls,
    )
    return open_waiting_out_a_holder(
        build, cfg.store_holder_wait_sec, cfg.port_file_retry_interval_sec
    )


def ensure_coordinator(
    coordinator_root: Path,
    *,
    config: LifecycleConfig | None = None,
    bind_host: str = "127.0.0.1",
    tls: TlsServerConfig | None = None,
) -> int:
    """Lazy-spawn entry point: the ``int`` form of
    :func:`ensure_coordinator_handle`, which spawns or joins the same way.

    Returns the port the coordinator is bound to, or ``-1`` wherever
    :func:`ensure_coordinator_handle` returns None; the caller (hook
    handler) treats -1 as "no coordinator available" and degrades
    gracefully. Raises what :func:`ensure_coordinator_handle` raises.

    The handle form also says whether this call bound the coordinator or
    joined one that this process or another process runs (#348). This form
    keeps returning a plain ``int`` so every ``== -1`` check keeps seeing
    the degrade.
    """
    handle = ensure_coordinator_handle(coordinator_root, config=config, bind_host=bind_host, tls=tls)
    return -1 if handle is None else handle.port


def connect_or_spawn(
    coordinator_root: Path,
    *,
    config: LifecycleConfig | None = None,
    bind_host: str = "127.0.0.1",
) -> int:
    """Hook-handler entry point.

    Read the port file → TCP-probe the port → on connect failure, call
    :func:`ensure_coordinator` once and retry the probe.

    It reports no :class:`SpawnOutcome`: its fast path answers from the pid
    file and a TCP probe without reaching the spawn loop, so it cannot say
    who bound the coordinator. A caller that needs to know whether it
    started the coordinator calls :func:`ensure_coordinator_handle` (#348).

    Raises :class:`~ccs.core.exceptions.CoherenceDirRefused` before the pid
    file is read (#498), and what :func:`ensure_coordinator` raises.
    """
    if not _FCNTL_AVAILABLE:
        return -1

    # The fast path never reaches the start's own check, and a linked pid file
    # naming a live port would join another workspace's coordinator.
    check_coherence_dir(coordinator_root)
    cfg = config or _DEFAULT_CONFIG
    pid_file = coordinator_root / ".coherence" / "server.pid"
    port = running_coordinator_port(pid_file, cfg, bind_host=bind_host)
    if port is not None:
        return port

    # Stale or absent — spawn (or join existing holder via fcntl race).
    port = ensure_coordinator(coordinator_root, config=cfg, bind_host=bind_host)
    if port == -1:
        return -1
    # ensure_coordinator already self-probes on the spawn path; here we
    # only re-probe if the caller landed in the loser-read path (where
    # the just-read port may belong to a coordinator mid-shutdown).
    if not tcp_probe(port, cfg, bind_host=bind_host):
        logger.warning("coordinator spawned at port=%d but TCP probe failed", port)
        # L3 observability: distinct reason — this is a stale/dying coordinator
        # (re-probe of an already-read port failed), NOT herd budget exhaustion.
        _record_spawn_join_exhaustion("loser_probe_failed")
        return -1
    return port


def stop_coordinator(coordinator_root: Path) -> bool:
    """Race-safe in-process shutdown.

    Returns True if a coordinator was running in *this* process and was
    cleanly stopped (the caller's invocation actually executed the
    sequence). Returns False if no such coordinator exists locally OR
    if idle-shutdown already completed it (caller's intent is fulfilled
    either way; the return distinguishes who did the work).
    """
    key = str(Path(coordinator_root).resolve())
    entry = _SPAWNED_REGISTRY.get(key)
    if entry is None:
        return False
    return _shutdown_sequence(entry)


def wait_for_shutdown(
    coordinator_root: Path,
    *,
    poll_interval_sec: float = 1.0,
    timeout_sec: float | None = None,
) -> bool:
    """KP-7 public API. Block until the coordinator at ``coordinator_root``
    has reached shutdown_done (idle-shutdown completed, stop_coordinator
    called, or shutdown raised). Returns True if shutdown completed, False
    if ``timeout_sec`` elapsed first or no in-process coordinator entry
    exists for this root.

    Designed for the ``agent-coherence-coordinator --_daemonized`` worker
    that needs to keep the main thread alive until daemon threads have
    cleanly torn down. Replaces direct reach-into ``_SPAWNED_REGISTRY``
    + ``entry.shutdown_done.is_set()`` polling.

    KeyboardInterrupt during the wait raises through to the caller so a
    SIGINT can trigger the caller's own ``stop_coordinator`` shutdown
    path (the wait itself never initiates shutdown — it only observes).
    """
    key = str(Path(coordinator_root).resolve())
    entry = _SPAWNED_REGISTRY.get(key)
    if entry is None:
        return False
    deadline: float | None = None
    if timeout_sec is not None:
        deadline = time.monotonic() + timeout_sec
    while not entry.shutdown_done.is_set():
        if deadline is not None and time.monotonic() >= deadline:
            return False
        time.sleep(poll_interval_sec)
    return True


#: How long :func:`run_until_stopped` waits between two looks at whether a stop
#: raised. A stop that completes, and an interrupt, end the wait at once.
_ABORTED_STOP_CHECK_SEC = 1.0


def run_until_stopped(coordinator_root: Path) -> None:
    """Block until the coordinator this process started for
    ``coordinator_root`` has stopped, and return at once when it has or when
    this process started none.

    For a process that runs a coordinator with no idle stop. A stop that raises
    keeps the workspace lock and is meant to be repeated, and the idle watcher,
    which repeats it otherwise, is not there: this repeats it, up to the number
    of attempts at which the sequence gives the lock up."""
    entry = _SPAWNED_REGISTRY.get(str(Path(coordinator_root).resolve()))
    if entry is None:
        return
    while not entry.shutdown_done.wait(_ABORTED_STOP_CHECK_SEC):
        if entry.coordinator.shutting_down:
            _shutdown_sequence(entry)


# ----------------------------------------------------------------------
# Internals — pid file, port file, sockets
# ----------------------------------------------------------------------


#: REL-06: cap on consecutive G4 aborts (coordinator.shutdown() raises)
#: before the lifecycle gives up on a clean teardown and force-closes the
#: flock so a fresh ensure_coordinator can re-spawn. The current G4
#: behaviour holds the flock indefinitely on every abort — that protects
#: in-flight handler state but means a wedged shutdown blocks all future
#: spawns for the workspace. Capping at 3 attempts (≈3 sweep ticks) gives
#: the coordinator a real chance to drain before we trade safety for
#: liveness.
_MAX_SHUTDOWN_RETRIES_BEFORE_ESCALATION = 3


@dataclass
class _SpawnedEntry:
    """Per-spawn state kept by the spawn-side process.

    The shutdown_lock + shutdown_done pair (G6 fix per subagent finding #6)
    mutexes the shutdown sequence so concurrent triggers (stop_coordinator +
    _idle_shutdown_loop) cannot interleave pid-file writes or double-close
    the lock_fd. The first caller acquires the lock, runs the sequence,
    sets shutdown_done; subsequent callers acquire the lock, see done=True,
    return immediately.

    REL-06: ``shutdown_abort_count`` tracks consecutive G4 aborts so the
    idle loop can escalate after a bounded number of failures rather than
    holding the flock indefinitely on a wedged shutdown.

    #348: ``binder_pid`` is the pid of the process that bound the
    coordinator. A child forked after the bind inherits the entry but not
    that pid, so the G3 short-circuit tells the parent's coordinator from
    one the child bound itself. ``bound_marker`` is the coordinator's pair
    in :data:`_BOUND_IN_THIS_PROCESS`, dropped when its shutdown completes.
    """

    coordinator: CoordinatorHTTPServer
    lock_fd: int
    coherence_dir: Path
    shutdown_lock: threading.Lock
    shutdown_done: threading.Event
    shutdown_abort_count: int = 0
    binder_pid: int = field(default_factory=os.getpid)
    bound_marker: tuple[str, int] | None = None


#: Maps coordinator_root → _SpawnedEntry. Only the spawn-side ever populates
#: this; loser-side and other-process paths don't have a Coordinator instance
#: to manage.
_SPAWNED_REGISTRY: dict[str, _SpawnedEntry] = {}

#: #348: the (resolved root, port) of every coordinator this process has bound
#: and not yet shut down. The winner adds its pair immediately BEFORE it
#: writes the port to the pid file. A pair is dropped when its coordinator's
#: shutdown completes, which first drops the port from the pid file, or when
#: the start fails before the coordinator is registered, so a long-lived host
#: keeps no pair per past start. :func:`_classify_join` reads it to tell a
#: same-process join from an other-process one. :data:`_SPAWNED_REGISTRY`
#: cannot serve: its insert lands after the port is already visible to joiners.
_BOUND_IN_THIS_PROCESS: set[tuple[str, int]] = set()


def _classify_join(key: str, binder_pid: int | None, port: int) -> SpawnOutcome:
    """The outcome of a join through the pid file (#348): JOINED_SAME_PROCESS
    iff the pid file names this process AND this process marked ``(key,
    port)`` when it bound; JOINED_OTHER_PROCESS otherwise, an unparsable pid
    line included.

    Each condition closes a hole the other leaves open:
    - the pid check defeats the marker set a forked child inherits from
      the binder, since the pid file names the parent, not the child;
    - the marker defeats a pid collision across PID namespaces that share
      one volume, where another container's binder can carry this pid.
    The winner adds the marker before the port becomes visible, so a
    same-process joiner that has read the port always finds it.
    """
    if binder_pid == os.getpid() and (key, port) in _BOUND_IN_THIS_PROCESS:
        return SpawnOutcome.JOINED_SAME_PROCESS
    return SpawnOutcome.JOINED_OTHER_PROCESS


def _ensure_coherence_dir(coordinator_root: Path) -> Path | None:
    """Create ``<root>/.coherence/`` with mode 0700, re-tightening an existing
    dir to 0700 if it pre-exists at a looser mode. Returns the dir path, or None
    if the parent repo is read-only.

    Raises :class:`~ccs.core.exceptions.CoherenceDirRefused` before it creates
    or changes anything when ``.coherence`` is a symlink or not a directory, or
    holds a symlink, FIFO, socket or device (#498): a cloned repository can
    commit one, and the start would then write its state where the link points.

    Also writes ``.coherence/.gitignore`` containing ``*`` per KTD-13 so
    a careless ``git add .`` doesn't accidentally commit the SQLite
    state.db (containing MESI state + agent UUIDs), the hook.secret
    (a credential), or the server.pid file. The README claims these are
    auto-gitignored — this is the implementation.
    """
    # Before the mkdir: it follows a linked .coherence, and a dangling one would
    # surface as EEXIST instead of as the link.
    check_coherence_dir(coordinator_root)
    coherence_dir = coordinator_root / ".coherence"
    try:
        coherence_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    except OSError as exc:
        logger.warning(
            "cannot create .coherence directory under %s: %s — coordinator disabled",
            coordinator_root, exc,
        )
        return None
    if _tighten_mode(coherence_dir):
        # The first check passes a .coherence it cannot list; after the repair it
        # can list it, so a link there is refused before anything is written.
        check_coherence_dir(coordinator_root)
    _write_gitignore_once(coherence_dir)
    return coherence_dir


def _tighten_mode(coherence_dir: Path) -> bool:
    """Re-assert 0700 on ``coherence_dir``. True when the caller must check it
    again: the mode changed, or it is no longer a directory."""
    # ``mkdir(mode=0o700)`` does NOT chmod an ALREADY-EXISTING directory, so a
    # ``.coherence/`` that pre-existed at a looser mode (e.g. 0755 from a careless
    # ``mkdir`` or an older tool) would keep it — leaving the SQLite state.db,
    # the hook.secret credential, and the pidfile group/world-accessible.
    # Re-assert the 0700 guarantee unconditionally (idempotent); warn once when
    # we actually had to tighten an existing dir from a more-permissive mode.
    try:
        # lstat: stat follows a link made since the check, and so would the chmod.
        prior = os.lstat(coherence_dir).st_mode
        if not stat.S_ISDIR(prior):
            return True
        prior_mode = prior & 0o777
        if prior_mode == 0o700:
            return False
        os.chmod(coherence_dir, 0o700)
    except OSError as exc:
        logger.warning(
            "could not re-assert 0700 on .coherence directory %s: %s",
            coherence_dir, exc,
        )
        return False
    if prior_mode & 0o077:
        logger.warning(
            "tightened existing .coherence directory %s from mode %o to "
            "0700 (it exposed group/world bits; the SQLite state, the "
            "hook.secret credential and the pidfile must not be readable "
            "outside the owner)",
            coherence_dir, prior_mode,
        )
    return True


def _write_gitignore_once(coherence_dir: Path) -> None:
    """Write ``.gitignore`` only if missing, to avoid clobbering any operator
    customization. ``O_EXCL`` also never follows a link at the name, which the
    start check refuses, so one made after it is left alone. The write and the
    close go through ``FileIO``: an ``os.close`` here shifts the descriptor
    numbers the lifecycle tests count closes by."""
    gitignore = coherence_dir / ".gitignore"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        with io.FileIO(os.open(gitignore, flags, 0o666), "w", closefd=True) as handle:
            handle.write(b"*\n")
    except FileExistsError:
        pass
    except OSError as exc:
        logger.warning(
            "could not write %s: %s — workspace data risks being committed",
            gitignore, exc,
        )


def _open_pidfile(pid_file: Path) -> int | None:
    """Open (creating if needed) the pid file with mode 0600 for fcntl use.

    ``O_NOFOLLOW``: a repository can commit ``server.pid`` as a symlink, and a
    start would then write its pid and port over the file the link names, or
    create that file (#464). The start check refuses such a link first, so one
    met here was made since: it raises the same
    :class:`~ccs.core.exceptions.CoherenceDirRefused` (#498). Any other failure
    returns None."""
    try:
        fd = os.open(pid_file, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    except OSError as exc:
        # os.path.islink: Path.is_symlink raises where it cannot look, and this
        # path must return None.
        if os.path.islink(pid_file):
            raise entry_link_refused(pid_file) from exc
        logger.warning("cannot open pid file %s: %s", pid_file, exc)
        return None
    return fd


def _close_quiet(fd: int) -> None:
    """Best-effort close. Swallows OSError so cleanup paths can chain
    without separate try/except blocks — closing an already-bad fd just
    means the underlying file was already gone."""
    try:
        os.close(fd)
    except OSError:
        pass


def _inode_matches(fd: int, path: Path) -> bool:
    """KTD-H Unit 5 L1 helper. Returns True iff the file currently at
    ``path`` shares (st_dev, st_ino) with the open ``fd``. Used to detect
    the unlink-and-recreate race where an external ``rm -rf .coherence/``
    leaves our fd orphaned on a no-longer-reachable inode.

    Returns False on any stat/fstat failure or mismatch — caller treats
    that as "revalidate" rather than trying to disambiguate. Cost is
    roughly two syscalls (~50μs) per call, executed once per retry
    iteration."""
    try:
        fd_stat = os.fstat(fd)
    except OSError:
        return False
    try:
        path_stat = os.stat(path)
    except OSError:
        # Path was unlinked, or its parent dir was. Definitely mismatch.
        return False
    return (fd_stat.st_dev, fd_stat.st_ino) == (path_stat.st_dev, path_stat.st_ino)


def _write_pidfile(fd: int, pid: int, port: int) -> None:
    """Replace the pid file's contents with ``<pid>\\n<port>\\n`` and fsync.
    The fd must hold the exclusive flock."""
    os.lseek(fd, 0, os.SEEK_SET)
    os.ftruncate(fd, 0)
    payload = f"{pid}\n{port}\n".encode("utf-8")
    written = 0
    while written < len(payload):
        n = os.write(fd, payload[written:])
        if n == 0:  # defensive — write should always make progress
            break
        written += n
    os.fsync(fd)


def _names_another_runtime(fd: int) -> bool:
    """Whether the pid file behind ``fd`` carries a ``backend=`` line (#348).

    The plugin's Node coordinator writes ``<pid>\\n<port>\\nbackend=node\\n``
    and holds no flock, so a free flock does not show that it stopped. A
    start leaves such a file as it is: the store open refuses a Node store,
    and blanking the port would hide the running coordinator from its own
    clients."""
    try:
        head = os.pread(fd, 4096, 0)
    except OSError:
        return False
    lines = head.decode("utf-8", errors="replace").splitlines()
    return len(lines) >= 3 and lines[2].startswith("backend=")


def _rewrite_pidfile_drop_port(fd: int, pid: int) -> None:
    """Idle-shutdown step: rewrite the pid file with just ``<pid>\\n``.
    Callers must hold the flock. A subsequent ensure_coordinator call
    that acquires the lock will see an empty port and re-spawn."""
    os.lseek(fd, 0, os.SEEK_SET)
    os.ftruncate(fd, 0)
    os.write(fd, f"{pid}\n".encode("utf-8"))
    os.fsync(fd)


def read_port_from_file(pid_file: Path) -> int | None:
    """Read the port line from the pid file. Returns None if absent,
    empty, malformed, or the file doesn't exist.

    Public API (promoted from the private ``read_port_from_file`` per
    P2 ce-review fix #17 / maintainability + kieran-python). CLI scripts
    and external callers should use this function rather than reaching
    into the underscore-prefixed name."""
    return _read_pidfile(pid_file)[1]


def _read_pidfile(pid_file: Path) -> tuple[int | None, int | None]:
    """``(pid, port)`` from ONE read of the pid file (#348). Either is None
    when its line is absent or malformed, and both are when the file cannot
    be read. The port is validated exactly as :func:`read_port_from_file`
    always has; a pid must be positive."""
    lines = read_pid_lines(pid_file)
    return lines.pid, lines.port


def _names_an_exited_binder(binder_pid: int | None) -> bool:
    return binder_pid is not None and not pid_is_alive(binder_pid)


def running_coordinator_port(
    pid_file: Path, cfg: LifecycleConfig, *, bind_host: str = "127.0.0.1"
) -> int | None:
    """The port of the coordinator ``pid_file`` names, when that coordinator
    still runs and its port answers; otherwise None.

    A coordinator that exited without a stop leaves its pid file behind, and
    another process may then listen on its port. That process is not the
    coordinator (#503): it neither counts as one already running nor gets a
    request."""
    lines = read_pid_lines(pid_file)
    if lines.port is None or exit_evidence(pid_file, lines) is not None:
        return None
    return lines.port if tcp_probe(lines.port, cfg, bind_host=bind_host) else None


def _read_port_with_retry(pid_file: Path, cfg: LifecycleConfig) -> int:
    """Bounded retry for the brief window where the holder has the lock
    but hasn't written the port yet. Returns -1 if the retry exhausts.

    P2 ce-review fix #20 (maintainability + reliability): kept as a
    TEST-ONLY utility. Production callers use the unified spawn-or-join
    loop in :func:`ensure_coordinator` which handles the same retry
    pattern alongside flock acquisition (G1 fix). Do not call from
    production code paths — the inlined version covers both port-read
    and lock-acquire retries simultaneously."""
    for _ in range(cfg.port_file_retry_attempts):
        port = read_port_from_file(pid_file)
        if port is not None:
            return port
        time.sleep(cfg.port_file_retry_interval_sec)
    logger.warning(
        "loser path: port file %s never populated within %dms",
        pid_file,
        int(cfg.port_file_retry_attempts * cfg.port_file_retry_interval_sec * 1000),
    )
    return -1


def tcp_probe(port: int, cfg: LifecycleConfig, *, bind_host: str = "127.0.0.1") -> bool:
    """Loser-side / generic TCP probe with the connect_retry budget. Used
    by hook-handler-style callers that have already paid a port-read.

    Public API (promoted from the private ``tcp_probe`` per P2 ce-review
    fix #17). The underscore-prefixed alias is retained for backward
    compatibility with internal callers."""
    return _probe_with_budget(
        port, bind_host, cfg.connect_retry_attempts, cfg.connect_retry_interval_sec
    )


def _self_probe(port: int, cfg: LifecycleConfig, *, bind_host: str = "127.0.0.1") -> bool:
    """Spawn-side self-probe with the much larger spawn budget. G2 fix:
    the spawning process knows it just bound the socket and can afford to
    wait for the daemon thread to reach serve_forever's accept loop."""
    return _probe_with_budget(
        port, bind_host, cfg.spawn_self_probe_attempts, cfg.spawn_self_probe_interval_sec
    )


def _probe_with_budget(port: int, bind_host: str, attempts: int, interval_sec: float) -> bool:
    """Shared TCP-probe implementation. residual[3] fix: bind_host is no
    longer hardcoded to 127.0.0.1 — important if a caller ever opts into
    a non-loopback bind."""
    for _ in range(attempts):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(0.250)
        try:
            sock.connect((bind_host, port))
            return True
        except OSError:
            pass
        finally:
            sock.close()
        time.sleep(interval_sec)
    return False


# ----------------------------------------------------------------------
# Background threads — sweep + idle shutdown
# ----------------------------------------------------------------------


def _sweep_enabled(cfg: LifecycleConfig) -> bool:
    """Whether lifecycle runs the sweep at all: the one rule both
    :func:`_start_background_threads` and :func:`_published_sweep_thresholds`
    follow, so the thresholds are reported exactly when a sweep starts."""
    return cfg.sweep_interval_sec > 0


def _published_sweep_thresholds(cfg: LifecycleConfig) -> tuple[int | None, int | None]:
    """The (heartbeat timeout, max hold) pair the coordinator reports as
    enforced (#187), or ``(None, None)`` when no sweep enforces them.

    Decides only what to publish; :func:`_start_background_threads` still
    starts the sweep whenever :func:`_sweep_enabled` holds. A threshold below
    1 makes every stable-grant pass raise (each pass logs it), so nothing
    enforces the configured pair and neither value is reported. So does a
    transient timeout below 1: :func:`_sweep_loop` runs the transient pass
    first in the same ``try``, it raises, and the stable-grant pass never runs.
    """
    if not _sweep_enabled(cfg):
        return None, None
    if cfg.grant_heartbeat_timeout_sec < 1 or cfg.grant_max_hold_sec < 1:
        return None, None
    if cfg.transient_timeout_sec < 1:
        return None, None
    return cfg.grant_heartbeat_timeout_sec, cfg.grant_max_hold_sec


_SWEEP_THRESHOLD_SETTINGS = ("grant_heartbeat_timeout_sec", "grant_max_hold_sec", "transient_timeout_sec")


def _is_waitable_interval(value: object) -> bool:
    """Whether the sweep loop can wait ``value`` seconds between two passes."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and 0 < value <= threading.TIMEOUT_MAX


def _settings_that_stop_a_store_sweep(cfg: LifecycleConfig) -> tuple[str, ...]:
    """The settings, each with its value, that leave no sweep ending grants in
    a Postgres store; empty when one does. The store refuses each pass whose
    thresholds :func:`is_store_threshold` does not accept. An interval that is
    not above 0 starts no sweep, and one too long to wait for ends it."""
    interval = () if _is_waitable_interval(cfg.sweep_interval_sec) else ("sweep_interval_sec",)
    thresholds = tuple(name for name in _SWEEP_THRESHOLD_SETTINGS if not is_store_threshold(getattr(cfg, name)))
    return tuple(f"{name} is {getattr(cfg, name)}" for name in interval + thresholds)


def _refuse_postgres_without_a_sweep(cfg: LifecycleConfig) -> None:
    """Refuse (cause ``config``) a start that selects Postgres with a sweep
    that is off or ends nothing. On SQLite that start serves, as it always has.
    Reads only which backend is selected: the build checks the selection."""
    if selected_backend_kind() != POSTGRES_BACKEND:
        return
    stopping = _settings_that_stop_a_store_sweep(cfg)
    if not stopping:
        return
    raise BackendBindRefused(
        BIND_CAUSE_CONFIG,
        f"{REGISTRY_URL_ENV} selects Postgres, where only the sweep ends the grant of an agent that went "
        f"silent, and the coordinator's settings stop the sweep: {', '.join(stopping)}; set the interval "
        "above 0 and each threshold to 1 or more, all of them finite",
    )


# The operating system's source, not the shared generator: the coordinator can
# run inside a program that seeds ``random``, where two of them would draw the
# same waits and every draw would move that program's own sequence.
_SWEEP_DELAYS = random.SystemRandom()


def _next_sweep_delay(interval_sec: float) -> float:
    """How long to wait before the next sweep: a new draw between half the
    interval and all of it, so coordinators that started together do not keep
    reading the store together. Never longer than the interval, which the
    foreign-write pass is sized from."""
    return _SWEEP_DELAYS.uniform(interval_sec / 2, interval_sec)


def _start_background_threads(entry: _SpawnedEntry, cfg: LifecycleConfig) -> None:
    """Start the sweep + idle-shutdown daemon threads."""
    if _sweep_enabled(cfg):
        sweep_thread = threading.Thread(
            target=_sweep_loop,
            args=(entry, cfg),
            name="coord-sweep",
            daemon=True,
        )
        sweep_thread.start()
    if cfg.idle_shutdown_sec > 0:
        idle_thread = threading.Thread(
            target=_idle_shutdown_loop,
            args=(entry, cfg),
            name="coord-idle",
            daemon=True,
        )
        idle_thread.start()


def _sweep_time(coordinator: CoordinatorHTTPServer, now_tick: int) -> int | None:
    """The time the sweep's log lines carry, on the clock ``/status`` shows a
    reclaim's time on, or ``None`` when the store could not say. Best-effort:
    a line without a time costs less than a sweep that did not run."""
    try:
        return int(liveness_now(coordinator.registry, now_tick))
    except Exception as exc:  # noqa: BLE001 — a log field, best-effort
        logger.debug("sweep: the store's clock could not be read: %s", exc)
        return None


def _report_sweep_reclaims(
    coordinator: CoordinatorHTTPServer,
    reclaims: list[tuple[UUID, UUID, str]],
    swept_at: int | None,
) -> None:
    """Count and log each reclaim the sweep landed (#195). Best-effort per
    entry: a failure for one never skips the rest, and never raises. With no
    ``swept_at`` the line names no time."""
    at_tick = "" if swept_at is None else f" tick={swept_at}"
    for artifact_id, agent_id, trigger in reclaims:
        try:
            coordinator.record_sweep_reclaim(trigger)
        except Exception:  # noqa: BLE001 — observability, best-effort
            logger.exception("sweep reclaim counter update failed")
        try:
            artifact = coordinator.registry.get_artifact(artifact_id)
            label = artifact.name if artifact is not None else str(artifact_id)
        except Exception:  # noqa: BLE001 — a log label, best-effort
            label = str(artifact_id)
        # The agent id is the non-reversible uuid5 /status already publishes
        # (R6): no session id, no session name, in the log line either.
        logger.warning(
            "sweep reclaimed grant: trigger=%s%s agent_id=%s artifact=%s",
            trigger,
            at_tick,
            agent_id,
            label,
        )


def _sweep_stable_grants(
    coordinator: CoordinatorHTTPServer, cfg: LifecycleConfig, now_tick: int
) -> int:
    """One sweep over the transients and grants, with its reclaims made
    observable (#195).

    ``CoordinatorService.enforce_liveness`` picks the sweep the registry's
    stamps call for: the two passes at ``now_tick``, the transient one first,
    or the store's own.

    ADV-004: each reclaim records a preemption notice for the victim under
    ``SWEEP_RECLAMATION_PREEMPTER_ID``, so its eventual post-edit gets the
    "reclaimed by coordinator sweep" error instead of a bare CoherenceError.

    #195: each reclaim is also logged and counted
    (``sweep_reclaims_total`` / ``sweep_reclaims_by_trigger``), so a tick that
    pulled a live grant no longer reads as a quiet tick. Both happen AFTER
    ``enforce_liveness`` returns: its ``on_reclaim`` runs inside
    the per-pair registry hold (KTD7 — no blocking on other threads), so the
    callback only records the notice and appends to a local list; the log
    handler's lock and the counter lock are taken outside the hold. WARNING,
    not INFO: the coordinator configures no logging, and Python's last-resort
    handler emits WARNING and above only, so an INFO line (like the
    reaped/evicted ones beside this) is dropped even by a host that keeps the
    coordinator's stderr; and a reclaim pulls a grant from a possibly live
    holder. (The detached ``agent-coherence-coordinator`` child sends stderr
    to /dev/null, so there the counter and ``/status`` are the surface.)
    The observability step is best-effort: a failure there is logged and never
    costs the tick its remaining passes. It runs in a ``finally``, so reclaims
    that landed before a mid-walk exception are still counted and logged.

    Returns the reclaimed count, as ``enforce_liveness`` does.
    """
    from ccs.adapters.claude_code.coordinator_server import (
        SWEEP_RECLAMATION_PREEMPTER_ID,
    )

    reclaims: list[tuple[UUID, UUID, str]] = []

    def _on_reclaim(artifact_id: UUID, agent_id: UUID, trigger: str) -> None:
        # Append FIRST: a notice-write failure below is caught and logged by
        # the service, and must not lose the reclaim from the count.
        reclaims.append((artifact_id, agent_id, trigger))
        # Float wall-clock time (the notice timestamp is operator-visible via
        # the F4 prose) rather than the integer sweep tick.
        coordinator.registry.record_preemption_notice(
            victim_agent_id=agent_id,
            artifact_id=artifact_id,
            preempter_agent_id=SWEEP_RECLAMATION_PREEMPTER_ID,
            preempted_at_unix_ts=time.time(),
        )

    # try/finally: the walk commits each pair on its own, so a later pair
    # raising (a store error mid-walk) leaves the earlier reclaims durable.
    # They are counted and logged on the way out all the same; otherwise the
    # tick reads as quiet in exactly the case an operator most needs it not
    # to. The exception still propagates to the caller unchanged. The time is
    # read before the sweep, so a store that fails during it cannot leave the
    # report waiting on that store.
    swept_at = _sweep_time(coordinator, now_tick)
    try:
        reclaimed = coordinator.service.enforce_liveness(
            current_tick=now_tick,
            thresholds=LivenessThresholds(
                transient_timeout=cfg.transient_timeout_sec,
                heartbeat_timeout=cfg.grant_heartbeat_timeout_sec,
                max_hold=cfg.grant_max_hold_sec,
            ),
            on_reclaim=_on_reclaim,
        )
    finally:
        _report_sweep_reclaims(coordinator, reclaims, swept_at)
    return reclaimed


def _sweep_loop(entry: _SpawnedEntry, cfg: LifecycleConfig) -> None:
    """Periodic sweep: transient → stable grant → notice eviction →
    transfer-record eviction.

    Order matters: transients are judged before stable grants
    (:func:`_sweep_stable_grants` runs both), so a stable sweep does not
    race entries that are mid-protocol. F2 notice eviction and the
    #185 transfer-record eviction last — both are pure storage reclaims
    and don't interact with grants (a live record is never evicted).

    ADV-004: stable-grant reclamation records a preemption notice for
    the reclaimed victim so the victim's eventual post-edit gets an
    enriched "reclaimed by coordinator sweep" error instead of a
    generic CoherenceError with no context. The sentinel preempter
    UUID is ``SWEEP_RECLAMATION_PREEMPTER_ID`` (imported lazily to
    avoid an import cycle at module load). See :func:`_sweep_stable_grants`.
    """
    # Lazy import — coordinator_server imports lifecycle's
    # CoordinatorHTTPServer; importing back at module load would cycle.
    from ccs.adapters.claude_code.coordinator_server import (
        _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC,
        monotonic_seconds,
    )
    from ccs.adapters.claude_code.foreign_write_detector import run_detection_pass

    coordinator = entry.coordinator
    # Held across ticks for this coordinator: which files the detector has
    # already read, by size and modification time. It carries no coordination
    # state and no safety comparand — only a hint about what is worth
    # re-reading, so a stale entry costs one extra read and never a wrong count.
    detection_stat_cache: dict[str, tuple[tuple[int, int], str]] = {}
    # Also held across ticks for this coordinator: which permanent poll faults
    # have already been reported. A workspace that is not a git repository can
    # never be polled, and logging that once per sweep interval for the life of
    # the coordinator buries the failures an operator can act on.
    detection_reported_faults: set[str] = set()
    # And when detection last recorded a tick, so a sweep that stalls — a
    # suspended host, or the safety passes above stuck on the store — ends the
    # observed interval instead of being interpolated across. The pass cannot
    # see the interval in which it did not run; the distance back to the last
    # tick is the only evidence it left.
    detection_tick_clock: dict[str, float] = {}

    while not coordinator.shutting_down:
        time.sleep(_next_sweep_delay(cfg.sweep_interval_sec))
        if coordinator.shutting_down:
            break
        # The sweep tick MUST share the basis the heartbeat handlers seed from
        # (``monotonic_seconds`` == ``int(time.time())``, wall-clock seconds): the
        # grant heartbeat handlers, the session heartbeat, and ``begin_session``'s
        # ``created_at_tick`` are ALL seeded from ``monotonic_seconds()``. Using
        # ``int(time.monotonic())`` here (a boot-relative clock ~1.7e9 below
        # wall-clock) made ``current_tick - last_hb`` permanently negative, so the
        # transient, grant, AND session sweeps never fired over the HTTP transport
        # (heartbeat timeouts + the absolute-age ceiling silently inoperative).
        # Wall-clock also survives a restart — the basis ``deadline_tick`` and the
        # session ceiling need; monotonic resets on reboot and would break those.
        now_tick = monotonic_seconds()
        try:
            _sweep_stable_grants(coordinator, cfg, now_tick)
            # SB-17 / TX-1 Unit 5 / R4: the session-liveness sweep — a SEPARATE
            # axis from the grant sweep above (a snapshot session holds no MESI
            # grant, so the grant sweep can never see it). Reaps a session whose
            # heartbeat lease has gone stale, dropping its pins so its pinned
            # versions become collectible again; afterward a session_read /
            # session_commit on that token fails closed with session_invalidated.
            # Reuses the SAME staleness predicate + the grant heartbeat timeout
            # knob. Best-effort like the rest of the sweep (the outer try guards
            # it). A slow-but-live session that keeps heartbeating is NOT reaped.
            # A REMOTE client refreshes its lease via the HTTP
            # POST /session/heartbeat endpoint; an abandoned session is reaped
            # fail-closed (session_invalidated, never wrong bytes) once the lease
            # goes stale or the absolute-age ceiling fires, with durable-only
            # post-restart sessions bounded by that ceiling.
            reaped_sessions = coordinator.service.enforce_session_liveness(
                current_tick=now_tick,
                heartbeat_timeout_ticks=cfg.grant_heartbeat_timeout_sec,
            )
            if reaped_sessions:
                logger.info(
                    "sweep reaped %d stale snapshot session(s)", reaped_sessions
                )
            evicted = coordinator.registry.evict_stale_notices(
                max_age_sec=cfg.notice_evict_max_age_sec,
            )
            if evicted:
                logger.info("sweep evicted %d stale preemption notice(s)", evicted)
            # #185: drop transfer records no longer live and older than
            # the knob. On sqlite the age runs from the later of the record's
            # and its artifact's last update, so a version-move ending stays
            # readable; the in-memory registry keeps no artifact wall-clock
            # stamp and ages from the record's own update alone.
            evicted_records = coordinator.registry.evict_transfer_records(
                max_age_sec=cfg.transfer_record_evict_max_age_sec,
            )
            if evicted_records:
                logger.info("sweep evicted %d ended transfer record(s)", evicted_records)
        except Exception as exc:
            # Sweep is best-effort — never crash the coordinator.
            logger.exception("sweep tick failed: %s", exc)
        # Foreign-write detection: a sixth pass, deliberately OUTSIDE the try
        # above rather than appended inside it. The five passes share one
        # best-effort guard, so a detection failure inside it would cost the
        # tick's reclamation work; and running detection only when all five
        # succeeded would make the instrument's own liveness depend on theirs.
        # Two separate guards keep the failure domains apart in both
        # directions. ``run_detection_pass`` raises nothing by contract.
        #
        # The poll gets one sweep interval as its whole budget, not per batch:
        # detection runs in this loop, so an instrument that overruns delays the
        # next tick's grant reclamation. Exhausting it fails the poll honestly,
        # which leaves the tick unrecorded and the gap visible.
        #
        # The window is the shipped benign commit-to-disk lag plus one tick.
        # They are otherwise both 5.0s and the comparison is inclusive, so a
        # mediated commit first observed on the next tick would sit exactly on
        # the boundary and jitter would decide whether it read as foreign.
        run_detection_pass(
            coordinator,
            now_unix=now_tick,
            window_sec=_SHARED_FOREIGN_DENY_LAG_WINDOW_SEC + cfg.sweep_interval_sec,
            poll_budget_sec=cfg.sweep_interval_sec,
            stat_cache=detection_stat_cache,
            reported_faults=detection_reported_faults,
            tick_clock=detection_tick_clock,
            # Three sweep intervals of slack: one tick that arrives late
            # because the five passes ahead of it ran long must not fragment a
            # healthy run, but a stall long enough to hide a write must not be
            # read as continuously observed either.
            max_gap_sec=cfg.sweep_interval_sec * 3,
        )


def _idle_shutdown_loop(entry: _SpawnedEntry, cfg: LifecycleConfig) -> None:
    """Monotonic idle watcher. When ``idle_seconds >= idle_shutdown_sec``,
    runs the race-safe shutdown sequence. Finding L5: ``idle_seconds`` is now a
    monotonic delta, so a wall-clock (NTP / suspend-resume) step no longer
    misfires or defers idle shutdown.

    P2 ce-review fix #7 (reliability): retry shutdown on the next tick if
    G4 abort path fired (coordinator.shutdown raised) — previously the
    loop exited permanently on the first attempt, leaving flock held
    forever and the idle thread dead.
    """
    coordinator = entry.coordinator
    while not coordinator.shutting_down:
        time.sleep(cfg.sweep_interval_sec)
        if coordinator.shutting_down:
            break
        # P3 ce-review fix #39: use the public idle_seconds property (was
        # private _last_request_at + type: ignore).
        idle_for = coordinator.idle_seconds
        if idle_for >= cfg.idle_shutdown_sec:
            logger.info(
                "coordinator idle for %.0fs (>= %ss threshold) — shutting down",
                idle_for, cfg.idle_shutdown_sec,
            )
            _shutdown_sequence(entry)
            if entry.shutdown_done.is_set():
                return
            # G4 abort: shutdown_done NOT set — loop continues so the next
            # sweep tick will retry. Stable-grant reclamation
            # (max_hold_ticks) remains the long-term safety net but we
            # should still try again ourselves rather than wedging the
            # idle thread.
            logger.warning(
                "shutdown aborted (G4); will retry on next sweep tick"
            )


def _shutdown_sequence(entry: _SpawnedEntry) -> bool:
    """Race-safe, mutexed shutdown.

    Concurrent triggers (stop_coordinator + idle-shutdown thread) are
    serialized by ``entry.shutdown_lock``. The first caller runs the
    sequence; subsequent callers see ``shutdown_done`` set and return
    immediately without touching pid file or fd.

    Ordering (revised per subagent findings G4 + G5):
      1. Drop the port from the pid file FIRST. This closes the cascade
         window in G5: loser readers immediately see "no port" instead
         of a port pointing at a coordinator that's about to die.
      2. Set the coordinator's shutting_down flag (handlers 503).
      3. Run coordinator.shutdown() — blocks on serve_forever exit and
         drains in-flight handlers. If THIS raises (G4), we ABORT: the
         lock stays held, the pid file stays port-empty, and the next
         spawn-side caller will retry. Stable-grant reclamation
         (max_hold_ticks) provides the long-term safety net.
      4. Drop the registry entry, before the flock is free for the next
         coordinator to start and insert its own (#424). An aborted sequence
         keeps it, so a retry can find it.
      5. Release the flock.
      6. Close the fd.

    Returns True if this caller's invocation actually ran the sequence
    (whether it completed cleanly OR aborted on G4). Returns False only
    when shutdown_done was already set on entry (no-op).

    To check whether shutdown ACTUALLY COMPLETED (vs aborted via G4),
    check ``entry.shutdown_done.is_set()`` after the call — that's the
    truth source. The return value is "did THIS caller execute the
    sequence body" so concurrent callers can distinguish "I did the
    work" from "someone else already did it".
    """
    with entry.shutdown_lock:
        if entry.shutdown_done.is_set():
            return False

        coordinator = entry.coordinator
        lock_fd = entry.lock_fd

        # Step 1 (G5): drop port FIRST so loser readers don't get a
        # stale-but-live port during the shutdown drain window.
        try:
            _rewrite_pidfile_drop_port(lock_fd, os.getpid())
        except OSError as exc:
            logger.warning(
                "could not drop port from pid file during shutdown: %s — "
                "loser readers may still see stale port",
                exc,
            )

        # Step 2 + 3: shut down the HTTP server. If this raises, abort the
        # sequence — leave the lock held so no new coordinator can spawn
        # while in-flight handlers are still running against a partially
        # torn-down state.
        try:
            coordinator.shutdown()
        except Exception as exc:
            entry.shutdown_abort_count += 1
            # REL-06: after N consecutive G4 aborts the operator's only
            # recovery path was "kill the process and let stable-grant
            # reclamation eventually clear the M/E slots, then ensure
            # a fresh spawn". That's a load-bearing safety net but it's
            # ~1800s in the worst case (max_hold_ticks default). Once
            # we've exhausted our patience for the coordinator to drain
            # cleanly, ESCALATE: release the flock + mark shutdown_done
            # so a fresh ensure_coordinator can re-spawn immediately.
            # Logged at CRITICAL with the escalation reason — operator
            # can correlate with any in-flight handler state in their
            # diagnostic surface.
            if entry.shutdown_abort_count >= _MAX_SHUTDOWN_RETRIES_BEFORE_ESCALATION:
                logger.critical(
                    "coordinator.shutdown failed %d consecutive times "
                    "(>= escalation threshold %d). ESCALATING: releasing "
                    "flock + marking shutdown_done so a fresh spawn can "
                    "proceed. In-flight handler state may be inconsistent. "
                    "Underlying error: %s",
                    entry.shutdown_abort_count,
                    _MAX_SHUTDOWN_RETRIES_BEFORE_ESCALATION,
                    exc,
                )
                _drop_registration(entry)
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                _close_quiet(lock_fd)
                _forget_bind(entry)
                entry.shutdown_done.set()
                return True
            logger.critical(
                "coordinator.shutdown failed (attempt %d/%d); aborting "
                "shutdown sequence with lock still held. Stable-grant "
                "reclamation is the recovery path. Underlying error: %s",
                entry.shutdown_abort_count,
                _MAX_SHUTDOWN_RETRIES_BEFORE_ESCALATION,
                exc,
            )
            # shutdown_done remains UNSET so a retry is possible. Return
            # True because this invocation DID run the sequence body
            # (whose outcome was abort). Caller can inspect
            # entry.shutdown_done to distinguish complete vs aborted.
            return True

        _drop_registration(entry)

        # Step 5 + 6: release the flock + close fd. Wrap each in try/except
        # so a failure at this stage (rare — lock already validly held)
        # doesn't crash but still marks the sequence done.
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        except OSError as exc:
            logger.warning("could not release flock during shutdown: %s", exc)
        try:
            os.close(lock_fd)
        except OSError:
            pass

        _forget_bind(entry)
        entry.shutdown_done.set()
        return True


def _drop_registration(entry: _SpawnedEntry) -> None:
    """Remove a coordinator that has shut down from the registry (#424). A
    caller removing it after the flock release could drop the entry of the
    coordinator started next.

    The flock alone does not make the key this entry's: with ``.coherence/``
    removed, the flock of the unlinked pid file excludes nobody, and a
    replacement may already hold the key."""
    key = str(entry.coordinator.coordinator_root)
    if _SPAWNED_REGISTRY.get(key) is entry:
        _SPAWNED_REGISTRY.pop(key, None)


def _forget_bind(entry: _SpawnedEntry) -> None:
    """Drop a shut-down coordinator's bind marker (#348). Step 1 of the
    shutdown already dropped its port from the pid file, so no later join
    reads that port and needs the marker."""
    if entry.bound_marker is not None:
        _BOUND_IN_THIS_PROCESS.discard(entry.bound_marker)


def _stop_registered_start(entry: _SpawnedEntry) -> None:
    """Stop a coordinator whose start raised after its registry insert (#429).

    The entry owns the lock fd from the insert on, so only its shutdown may
    close it: an entry left registered with a closed fd would write the pid
    line into whatever file reuses that number.

    Repeats an aborted sequence, which keeps the flock: the start has no
    caller left to retry it, and the idle thread stops at the first attempt.
    Escalation bounds the loop: the sequence completes at
    :data:`_MAX_SHUTDOWN_RETRIES_BEFORE_ESCALATION` aborts."""
    try:
        while not entry.shutdown_done.is_set():
            _shutdown_sequence(entry)
    finally:
        # A second interrupt escaped the sequence (#488), likely during the
        # drain, the slow step. The coordinator's shutdown runs once, so this
        # pass only releases what is left, and no caller has to finish it.
        if not entry.shutdown_done.is_set():
            _shutdown_sequence(entry)


def _abandon_unregistered_start(
    fd: int,
    coordinator: CoordinatorHTTPServer | None,
    bound_marker: tuple[str, int] | None,
) -> None:
    """Undo a start that raised before any registry insert (#429), without
    raising, so the caller re-raises the start's own failure. A second
    interrupt does escape, but only after the flock is released: no entry
    exists for anything to finish this later (#488).

    A marked bind may have written its port, so the pid file goes back to
    empty first, as the winner path leaves it: a reader must not join a
    coordinator that is about to stop."""
    try:
        if bound_marker is not None:
            try:
                os.ftruncate(fd, 0)
            except OSError as exc:
                logger.warning("could not clear the pid file after a failed start: %s", exc)
            _BOUND_IN_THIS_PROCESS.discard(bound_marker)
        if coordinator is not None:
            try:
                coordinator.shutdown()
            except Exception:  # noqa: BLE001 - the start's own failure is what the caller needs
                logger.exception("coordinator.shutdown raised while a failed start cleaned up")
    finally:
        _release_pidfile(fd)


def _release_pidfile(fd: int) -> None:
    """Release the flock and close its fd, never raising on the way. The
    explicit unlock matters: a forked child's copy of the fd would keep the
    lock through a close alone."""
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    _close_quiet(fd)


def _log_store_migration(coordinator_root: Path, migrated_from: int) -> None:
    """Say that this start moved the store forward (#345). The migration is
    one-way: a coordinator that expects the old schema refuses the store from
    then on. The store open calls this as soon as the store moved, so a start
    that fails later still says so (#417), and only a spawn passes it, so
    check_store's dry run on a copy stays silent."""
    logger.info(
        "coordinator migrated %s from registry schema %d to %d; a "
        "coordinator that expects schema %d refuses this store from now on",
        coordinator_root / ".coherence" / "state.db",
        migrated_from,
        SCHEMA_USER_VERSION,
        migrated_from,
    )


# ----------------------------------------------------------------------
# Backward-compat aliases removed (finding #46: all internal callers now
# import the public names directly via `read_port_from_file as read_port_from_file`
# or `tcp_probe as tcp_probe`). No alias needed.
