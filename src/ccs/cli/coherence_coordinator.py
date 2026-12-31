# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator`` — lazy-spawn the workspace coordinator.

Invoked by the plugin's ``bin/ensure-coordinator`` shim from the
``SessionStart`` hook. Cheap to re-invoke: if a coordinator is already
running for the workspace, returns immediately.

## Detach model

The coordinator must outlive this CLI invocation — Claude Code's
SessionStart hook expects the shim to exit promptly so the session can
proceed. We can't simply call :func:`ensure_coordinator` and return,
because :func:`ensure_coordinator` starts the HTTP server in a *daemon*
thread that dies the moment the parent process exits.

Pattern:

1. Parent process probes ``.coherence/server.pid``. If a coordinator is
   already up and TCP-reachable, print its port and exit 0 — no fork.
2. Otherwise, parent spawns a detached child via :class:`subprocess.Popen`
   with ``start_new_session=True``. The child runs in ``--_daemonized``
   mode: calls :func:`ensure_coordinator`, then blocks indefinitely so
   its daemon threads stay alive.
3. Parent polls ``.coherence/server.pid`` for the port to appear (the
   child writes it inside :func:`ensure_coordinator`). Once the port is
   visible and TCP-reachable, parent prints it and exits 0.
4. The child's stderr is ``/dev/null``. A start it refuses on its registry
   backend, or on its certificate or key, leaves one line in
   ``.coherence/start-refusal`` (the child's pid and the escaped message,
   mode 0600) and exits 2; the parent, which kept the child's handle, prints
   that line as soon as the child has exited and exits 2 instead of waiting
   out its port window.

The ``--_daemonized`` flag is intentionally underscore-prefixed: this is
the internal worker mode, not part of the user-facing CLI contract.

## Registry backend

Where this invocation would start a coordinator (``--no-detach``, or a
detached spawn once no coordinator runs), it first runs the start's own
checks of the backend ``CCS_REGISTRY_URL`` selects and of the workspace's
backend pin, and prints a refusal on one line. Joining a running coordinator
and ``--prepare-for-migration`` start nothing, so they skip those checks: a
shell without the URL can still drain a pinned workspace. With Postgres
selected, a port is printed only once the coordinator on it names Postgres
in its ``/status``; one that does not, or whose ``/status`` cannot be read,
is refused instead.

## Beyond loopback

A coordinator on a non-loopback ``--bind-host`` serves https with the
certificate and key that ``--tls-cert`` and ``--tls-key``, or
``CCS_SERVE_TLS_CERT_FILE`` and ``CCS_SERVE_TLS_KEY_FILE``, name. Every start
checks both files itself, before it spawns a worker, and the worker checks them
again. This command's own requests to that coordinator trust the CA in
``CCS_REMOTE_CA_FILE``, as any client does, else the system trust store. With
Postgres selected, a certificate those requests would refuse is refused before
the spawn. On SQLite, which does not compare the coordinator epoch a commit
names, such a start is refused.

## Service mode

``--serve --root DIR`` runs the coordinator in this process, in the foreground,
for a service manager (:mod:`ccs.cli._serve`, which has its exit codes). It
marks the workspace, and from then on this command and every client only join
the coordinator there and start none
(:mod:`ccs.adapters.claude_code.service_mark`). ``--print-unit USER --root DIR``
starts nothing: it prints a systemd unit that runs it
(:mod:`ccs.cli._service_unit`), or exits 2 when no unit can.

## Store check (#345)

``--check-store [--json]`` starts nothing. It says what a start would do to
``<root>/.coherence/state.db`` — open it unchanged, create it, migrate it
(after which a coordinator built for the old schema refuses it), or refuse it
— by running the start's writer open on a private copy
(:func:`ccs.adapters.claude_code.store_check.check_store`), and exits with
that outcome's code. It never creates ``.coherence/``. ``--json`` prints one
object (``kind: "store_check"``) carrying the outcome, the exit code, the
store path, ``coordinator_backend`` (always ``"python"``: the answer is for
this build's Python coordinator), ``registry_schema_version`` (this build's)
and ``store_registry_schema_version`` (the store's, or null), the reason and
a message; without it one plain line is printed, which ``--quiet``
suppresses.

## Key rotation

``--rotate-secret`` starts nothing. It replaces ``<root>/.coherence/hook.secret``
with a new key while no coordinator serves the workspace
(:func:`ccs.adapters.claude_code.secret_rotation.rotate_secret`), so the next
coordinator to start accepts only the new key. While one serves, it refuses
and names the step that stops it; it never stops one itself. It prints the
key file's path, never a key.

## Coordinator epoch

``--advance-epoch --reason TEXT`` starts nothing. In the Postgres store this
workspace is pinned to, it raises the coordinator epoch of the workspace's
tenant (:mod:`ccs.cli._advance_epoch`), so a commit that names the old number
is refused. It connects with the coordinator's own settings, so
``CCS_REGISTRY_URL`` and ``CCS_REGISTRY_SCHEMA`` have to be set as they are for
the coordinator, and the store records that login with the reason. It refuses
a store that is not the pinned one and a pin written elsewhere, as a start
does. A coordinator may be running, and goes on serving.

Exit codes (``--advance-epoch``):
- 0: the epoch was advanced
- 1: not in a git repository (no coordinator root resolved)
- 2: refused or not advanced, in this store or another: no Postgres pin, a pin
     or a store that is not this workspace's, a store that could not be
     reached, an advance the store did not make in time, or a usage error
- 3: cannot tell whether it was advanced: the store's answer was lost, or did
     not fit what this command read before. Advancing again is safe

Exit codes (``--rotate-secret``):
- 0: a new key was written, and ``server.pid`` was still the empty file the
     rotation locked
- 1: not in a git repository (no coordinator root resolved)
- 2: refused (a coordinator serves the workspace or the rotation cannot tell
     whether one does, no ``.coherence`` yet, the workspace lock could not be
     taken, ``server.pid`` was replaced or written while the rotation held
     it, or a platform without ``flock``), ``.coherence`` refused (a symlink
     or not a directory, or holding a symlink, FIFO, socket or device), the
     key could not be written, the new key was written but ``server.pid`` was
     replaced, written or unreadable after the rename, so the rotation could
     not confirm that no coordinator kept the
     old one (``SecretRotationUnconfirmed``; stop every coordinator for the
     workspace, then start one), or a usage error

Exit codes (spawn mode):
- 0: coordinator is up and reachable (port printed to stdout)
- 1: not in a git repository (no coordinator root resolved)
- 2: coordinator failed to spawn (platform unsupported, FS read-only,
     port never appeared in the file, or detached child crashed), the
     workspace's coordinator runs as a service that does not answer,
     ``.coherence`` is a symlink or not a directory, or holds a symlink
     (or a FIFO, socket or device), the start was refused on its registry
     backend, a coordinator of this workspace holds the workspace lock with
     nothing listening on its port (the message names its pid), a certificate,
     a key or one of their settings was refused, a non-loopback bind has no
     certificate, the coordinator already on that address speaks plain HTTP or
     serves another certificate, or a usage error

Exit codes (``--check-store``; 1 and 2 as above, 3-9 left to spawn mode):
- 0: current — a start opens the store unchanged
- 10: fresh — no store (or an empty one); a start creates it
- 11: will_migrate — a start migrates the store in place
- 12: newer — the store is past this build's schema; a start refuses it
- 13: foreign — the Node coordinator's ledger wrote it; a start refuses it
- 14: unusable — a start fails on the store itself
- 15: live — a coordinator is running; a start joins it, migrating nothing
  while it runs (the store is not read, so its schema is unknown). When that
  coordinator has nothing listening on its port, a start fails instead, and
  the message names its pid and port
- 16: cannot_tell — the check could not observe the answer
- 17: coherence_dir_refused — ``.coherence`` is a symlink or not a
  directory, or holds a symlink (or a FIFO, socket or device); a start
  refuses it
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import json
import logging
import os
import secrets
import shlex
import subprocess
import sys
import time
import urllib.error
from collections.abc import Mapping
from pathlib import Path
from typing import Sequence

from ccs.adapters.claude_code.auth import (
    assert_serve_transport_acknowledged,
    is_loopback_host,
    validate_bind_host,
)
from ccs.adapters.claude_code.backend_pin import check_start, refuse_uncompared_epoch
from ccs.adapters.claude_code.effect_reconciler import read_effect_reconciler
from ccs.adapters.claude_code.lifecycle import (
    LifecycleConfig,
    _ensure_coherence_dir,
    ensure_coordinator,
    running_coordinator_port,
    stop_coordinator,
)
from ccs.adapters.claude_code.lifecycle import (
    read_port_from_file as _read_port_from_file,
)
from ccs.adapters.claude_code.lifecycle import (
    tcp_probe as _tcp_probe,
)
from ccs.adapters.claude_code.regular_file import ReadStatus, read_state_file
from ccs.adapters.claude_code.resolver import find_coordinator_root
from ccs.adapters.claude_code.secret_rotation import rotate_secret
from ccs.adapters.claude_code.server_tls import TlsServerConfig, load_server_context
from ccs.adapters.claude_code.service_mark import runs_as_service, why_none_is_started
from ccs.adapters.claude_code.stale_worker import StaleWorker, end_stale_worker, find_stale_worker
from ccs.adapters.claude_code.state_dir import check_coherence_dir
from ccs.adapters.claude_code.store_check import (
    StoreCheck,
    StoreCheckOutcome,
    check_store,
    store_is_held,
    workspace_lock_held,
)
from ccs.cli._advance_epoch import reason_refusal, run_advance_epoch
from ccs.cli._coherence_client import CoordinatorUnavailable, err, escape_nonprintable, get
from ccs.cli._routed_start import (
    command_endpoint,
    how_to_stop,
    refuse_unverifiable_certificate,
    serve_tls_config,
    why_https_failed,
    why_not_this_coordinator,
)
from ccs.cli._serve import run_serve
from ccs.cli._service_unit import UnitRefused, render_unit
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    check_joined_backend,
    read_backend_selection,
    selected_backend_kind,
)
from ccs.coordinator.sqlite_registry import StoreHeldError
from ccs.core.exceptions import (
    BackendBindRefused,
    CoherenceDirRefused,
    InsecureTransportRefused,
    RedirectRefused,
    SecretRotationRefused,
    SecretRotationUnconfirmed,
    TlsConfigError,
    TlsVerificationFailed,
)

logger = logging.getLogger(__name__)

# --check-store exit codes (#345): a CLI contract a host hard-codes, so fixed
# once released. 0 is "nothing to do"; the rest sit at 10+ so a check code can
# never collide with a present or future spawn-mode code (1 = not a git repo,
# 2 = spawn failure or usage; 3-9 stay free for spawn mode).
_CHECK_STORE_EXIT_CODES: dict[StoreCheckOutcome, int] = {
    StoreCheckOutcome.CURRENT: 0,
    StoreCheckOutcome.FRESH: 10,
    StoreCheckOutcome.WILL_MIGRATE: 11,
    StoreCheckOutcome.NEWER: 12,
    StoreCheckOutcome.FOREIGN: 13,
    StoreCheckOutcome.UNUSABLE: 14,
    StoreCheckOutcome.LIVE: 15,
    StoreCheckOutcome.CANNOT_TELL: 16,
    StoreCheckOutcome.COHERENCE_DIR_REFUSED: 17,
}

# Import-time exhaustiveness pin (the coherence_replay pattern): an outcome
# added to StoreCheckOutcome without a code, a shared code, or a code that
# reads as "not a git repo" / "usage" must fail LOUDLY at import, not as a
# KeyError mid-check or a host acting on the wrong answer.
if (
    set(_CHECK_STORE_EXIT_CODES) != set(StoreCheckOutcome)
    or len(set(_CHECK_STORE_EXIT_CODES.values())) != len(_CHECK_STORE_EXIT_CODES)
    or set(_CHECK_STORE_EXIT_CODES.values()) & {1, 2}
):
    raise RuntimeError(
        "ccs.cli.coherence_coordinator: _CHECK_STORE_EXIT_CODES must map every "
        "StoreCheckOutcome to its own exit code, none of them 1 or 2 "
        f"(codes={sorted((o.value, c) for o, c in _CHECK_STORE_EXIT_CODES.items())}, "
        f"outcomes={sorted(o.value for o in StoreCheckOutcome)})."
    )

#: How long the parent polls for the detached child to write the port
#: file. Generous: cold Python interpreter + SQLite WAL setup + bind
#: can take several seconds on slow disks. A wall-clock deadline, not an
#: attempt count — each probe carries its own internal retry budget, and
#: multiplying the two silently inflated the window several-fold against
#: an unreachable routed host (past Claude Code's default hook timeout).
_DETACH_PORT_WAIT_TIMEOUT_SEC = 10.0
_DETACH_PORT_WAIT_INTERVAL_SEC = 0.1

#: The detached worker's refusal, left in ``.coherence`` for the parent that
#: spawned it: one line, the worker's pid, a space and the escaped message.
_START_REFUSAL_NAME = "start-refusal"
#: Far above any refusal line, two escaped workspace paths included; a larger
#: file is not a record.
_START_REFUSAL_MAX_BYTES = 65536


@dataclasses.dataclass(frozen=True)
class _Start:
    """What a port this invocation reports belongs to: the workspace, the
    host its coordinator binds, whether the port line is printed, and the
    certificate and key it serves https with, if any."""

    root: Path
    bind_host: str
    quiet: bool
    tls: TlsServerConfig | None = None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent-coherence-coordinator",
        description="Lazy-spawn the Claude Code coherence coordinator for this workspace.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="Override the coordinator root (default: walk up from cwd to git root).",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress the 'port=N' line on stdout (still exits 0 on success).",
    )
    parser.add_argument(
        "--bind-host",
        default="127.0.0.1",
        help=(
            "Address to bind the coordinator to (default: 127.0.0.1). A non-loopback "
            "private-range address (RFC-1918) requires CCS_REMOTE_COORDINATOR=1, a "
            "certificate and key (--tls-cert, --tls-key) and a store in Postgres "
            "(CCS_REGISTRY_URL); wildcard / public / loopback-alias are rejected."
        ),
    )
    parser.add_argument(
        "--tls-cert",
        default=None,
        metavar="FILE",
        help=(
            "PEM certificate to serve https with on a non-loopback --bind-host "
            "(or CCS_SERVE_TLS_CERT_FILE); it must be signed by a separate CA."
        ),
    )
    parser.add_argument(
        "--tls-key",
        default=None,
        metavar="FILE",
        help=(
            "PEM private key of --tls-cert (or CCS_SERVE_TLS_KEY_FILE); a file only "
            "its owner can read, without a passphrase."
        ),
    )
    parser.add_argument(
        "--prepare-for-migration",
        action="store_true",
        help=(
            "Drain and stop the Python coordinator serving this workspace: release "
            "every write grant it holds, then wait until the workspace lock is free. "
            "It converts no store, so a workspace stays on the coordinator that "
            "created its store. Exits 0 also when no coordinator runs."
        ),
    )
    parser.add_argument(
        "--check-store",
        action="store_true",
        help=(
            "Start nothing: say what starting a coordinator would do to "
            ".coherence/state.db (open it as is, create it, migrate it, or "
            "refuse it) and exit with that outcome's code: 0 current, 10 fresh, "
            "11 will_migrate, 12 newer, 13 foreign, 14 unusable, 15 live, "
            "16 cannot_tell, 17 coherence_dir_refused."
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="With --check-store: print the answer as one JSON object.",
    )
    parser.add_argument(
        "--rotate-secret",
        action="store_true",
        help=(
            "Start nothing: replace .coherence/hook.secret with a new key while "
            "no coordinator serves this workspace, so the next coordinator to "
            "start accepts only the new key. While one serves, it refuses and "
            "says how to stop it. Exits 0 when the new key is written and "
            "confirmed; 2 when it refuses, cannot write the key, or wrote the "
            "new key but could not confirm that no coordinator kept the old one; "
            "1 when no --root is given and no git repository is found."
        ),
    )
    parser.add_argument(
        "--advance-epoch",
        action="store_true",
        help=(
            "Start nothing: raise the coordinator epoch of this workspace in the "
            "Postgres store it is pinned to, so a commit made on an earlier read is "
            "refused. Do it once after a restore, before any coordinator starts on "
            "the copy. Needs --reason and the coordinator's CCS_REGISTRY_* settings. "
            "Exits 0 when advanced, 2 when refused or not advanced, 3 when it cannot "
            "tell, 1 when no --root is given and no git repository is found."
        ),
    )
    parser.add_argument(
        "--reason",
        default=None,
        metavar="TEXT",
        help="With --advance-epoch: why, in one line; the store keeps it with the login and the time.",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help=(
            "Run the coordinator in the foreground for a service manager: on 127.0.0.1 "
            "only, with no idle stop, until SIGTERM, SIGINT or --prepare-for-migration "
            "stops it. Needs --root. From then on no client starts a coordinator in the "
            "workspace. Exits 0 when stopped, 1 when the start failed, 2 when it was "
            "refused and a new start does not help, 3 when another coordinator or "
            "program holds the workspace or its store cannot be reached or logged in to."
        ),
    )
    parser.add_argument(
        "--print-unit",
        default=None,
        metavar="USER",
        help=(
            "Start nothing: print the systemd unit that runs --serve for --root as USER. "
            "Exits 2 when no unit can."
        ),
    )
    parser.add_argument(
        "--_daemonized",
        action="store_true",
        help=argparse.SUPPRESS,  # hidden — internal detached-worker flag
    )
    parser.add_argument(
        "--no-detach",
        action="store_true",
        help=argparse.SUPPRESS,  # hidden — test mode: in-process spawn
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _reject_rotate_secret_misuse(parser, args)
    _reject_check_store_misuse(parser, args)
    _reject_advance_epoch_misuse(parser, args)
    _reject_service_misuse(parser, args)

    root_arg = args.root if args.root is not None else find_coordinator_root()
    if root_arg is None:
        err("agent-coherence-coordinator: not in a git repository")
        return 1
    root = Path(root_arg).resolve()

    # #345: before the bind-host validation, because the check binds nothing
    # and dials no host the flag names (only the port of a lock holder it has
    # confirmed as this workspace's coordinator, on that coordinator's own
    # host), and before any spawn path, because it must never run
    # _ensure_coherence_dir (a check leaves the workspace as it found it).
    if args.check_store:
        return _run_check_store(root, as_json=args.json, quiet=args.quiet)
    # Before the bind-host validation and every spawn path: a rotation binds
    # and dials nothing, and must never start the coordinator it waits on.
    if args.rotate_secret:
        return _run_rotate_secret(root, quiet=args.quiet)
    # Here for the same reason, and it checks .coherence itself: its refusals
    # say that nothing was advanced.
    if args.advance_epoch:
        return run_advance_epoch(root, args.reason, quiet=args.quiet)
    # Both bind nothing the flag names, and the start checks .coherence itself.
    if args.print_unit is not None:
        return _run_print_unit(root, args.print_unit)
    if args.serve:
        return run_serve(root, quiet=args.quiet)

    # Validate here, not only in the forked child's server construction:
    # the parent dials this host directly for the reuse/spawn probes, and
    # 0.0.0.0 aliases to localhost at connect time — an unvalidated
    # wildcard would "pass" against a loopback coordinator instead of
    # being rejected as documented. Loopback returns without reading env.
    try:
        validate_bind_host(args.bind_host)
    except ValueError as exc:
        err(f"agent-coherence-coordinator: {exc}")
        return 2

    # #498: before every spawn-side mode and the reuse probe, so a link in
    # .coherence is named here and nothing is read, probed, drained or spawned.
    # The detached worker's stderr is /dev/null: this parent's line is the one
    # the user reads.
    try:
        check_coherence_dir(root)
    except CoherenceDirRefused as exc:
        return _print_refusal(exc)

    # Routed through the running coordinator so we invalidate every M/E
    # grant from the same process that owns the SQLite registry (the
    # operator's CLI invocation may not be that process when the
    # coordinator was detached on a prior session).
    if args.prepare_for_migration:
        return _run_prepare_for_migration(
            root, quiet=args.quiet, bind_host=args.bind_host
        )

    # Only a mode that starts a coordinator reads its certificate and key, so
    # the modes above can be given the start's own command line.
    try:
        tls = _checked_tls(args)
    except (TlsConfigError, ValueError) as exc:
        if args._daemonized:
            _record_start_refusal(root, exc)
        return _print_refusal(exc)

    # Daemonized worker mode: bind + serve, then block forever so the
    # daemon HTTP/sweep/idle threads stay alive.
    if args._daemonized:
        return _run_daemonized(root, bind_host=args.bind_host, tls=tls)

    # Test mode: keep the legacy in-process behavior so test_claude_code_cli
    # can spawn + assert in the same Python process. Not for users.
    if args.no_detach:
        try:
            _precheck_start(root, args.bind_host)
            port = ensure_coordinator(root, bind_host=args.bind_host, tls=tls)
        except (CoherenceDirRefused, StoreHeldError, BackendBindRefused, TlsConfigError) as exc:
            return _print_refusal(exc)
        if port == -1:
            err("agent-coherence-coordinator: coordinator could not be spawned")
            return 2
        start = _Start(root, args.bind_host, args.quiet, tls)
        if _refuse_other_coordinator(start, port):
            return 2
        if not args.quiet:
            print(f"port={port}", flush=True)
        return 0

    # Normal user path: probe for an existing coordinator first.
    pid_file = root / ".coherence" / "server.pid"
    existing_port = running_coordinator_port(pid_file, LifecycleConfig(), bind_host=args.bind_host)
    if existing_port is not None:
        return _report_port(_Start(root, args.bind_host, args.quiet, tls), existing_port)
    if runs_as_service(root):
        err(f"agent-coherence-coordinator: {escape_nonprintable(why_none_is_started(root, args.bind_host))}")
        return 2
    # A worker spawned beside it would lose the lock and join a port nothing
    # listens on, so the start would only time out.
    stale = find_stale_worker(root)
    if stale is not None and stale.confirmed:
        err(
            f"agent-coherence-coordinator: {_stale_worker_text(stale)}. No coordinator "
            f"can start here until it ends; end it with: agent-coherence-coordinator "
            f"--root {escape_nonprintable(shlex.quote(str(root)))} --prepare-for-migration"
        )
        return 2

    # No live coordinator, so this invocation starts one: its start checks run
    # here, where their refusal reaches the user.
    try:
        _precheck_start(root, args.bind_host)
        if tls is not None and selected_backend_kind() == POSTGRES_BACKEND:
            # The port is reported only once /status is read, over https.
            refuse_unverifiable_certificate(tls, args.bind_host)
    except (CoherenceDirRefused, BackendBindRefused, TlsConfigError, TlsVerificationFailed) as exc:
        return _print_refusal(exc)
    # Fork a detached child to run it.
    return _spawn_detached(root, quiet=args.quiet, bind_host=args.bind_host, tls=tls)


def _checked_tls(args: argparse.Namespace) -> TlsServerConfig | None:
    """The certificate and key this start serves with, or None on loopback.
    Checked here because a detached worker's refusal would reach no one until
    the port wait ran out. Raises :class:`TlsConfigError` for a setting or a
    file, :class:`ValueError` for a bind address that needs both."""
    tls = serve_tls_config(args.bind_host, args.tls_cert, args.tls_key)
    assert_serve_transport_acknowledged(args.bind_host, has_tls=tls is not None)
    if tls is not None:
        load_server_context(tls)
    return tls


def _print_refusal(exc: Exception) -> int:
    """Print a start's refusal on one line and return exit 2: of
    ``.coherence`` (#498), of a store another read-write handle holds
    (#453), of the registry backend the start selects, or of its certificate,
    key or bind address. The path in it comes from the workspace, so it is
    escaped."""
    err(f"agent-coherence-coordinator: {escape_nonprintable(str(exc))}")
    return 2


def _precheck_start(root: Path, bind_host: str) -> None:
    """The start's own checks of the registry backend the environment selects
    and whether it may serve ``bind_host``, of the workspace's backend pin and
    of its reconciler file, run where this invocation would start a
    coordinator: a detached worker's refusal would reach no one until the port
    wait ran out. Raises :class:`BackendBindRefused`, or
    :class:`CoherenceDirRefused` for a reconciler file the start cannot read as
    one reconciler.

    A ``.coherence`` this user cannot search leaves the pin to the worker,
    which repairs the mode of its own directory before its start reads it,
    as the ``.coherence`` check leaves such a directory to the worker."""
    selection = read_backend_selection()
    refuse_uncompared_epoch(selection.kind, bind_host)
    coherence_dir = root / ".coherence"
    if coherence_dir.is_dir() and not os.access(coherence_dir, os.X_OK):
        return
    # This command's start never feeds a state log.
    check_start(root, selection.kind, feeds_state_log=False)
    read_effect_reconciler(root)


def _report_port(start: _Start, port: int) -> int:
    """Print the port this invocation joined or started, and return 0. Beyond
    loopback, only when the coordinator on it serves this start's certificate.
    With Postgres selected, only once it names Postgres in its ``/status``: a
    spawner without the URL may have started it on SQLite, which no pin shows,
    since Postgres never served there. Otherwise the refusal is printed, with
    exit 2."""
    if _refuse_other_coordinator(start, port):
        return 2
    if selected_backend_kind() == POSTGRES_BACKEND:
        try:
            check_joined_backend(_status_body(start, port))
        except BackendBindRefused as exc:
            return _print_refusal(exc)
        except _CLIENT_REFUSALS as exc:
            address = f"{start.bind_host}:{port}"
            err(
                f"agent-coherence-coordinator: a coordinator is running on {address}, but its /status "
                f"could not be read: {escape_nonprintable(str(exc))}. {how_to_stop(start.root, address)}"
            )
            return 2
    if not start.quiet:
        print(f"port={port}", flush=True)
    return 0


def _refuse_other_coordinator(start: _Start, port: int) -> bool:
    """Whether a coordinator that does not serve this start's certificate, one
    started before it, holds the address; if so, say so on stderr."""
    if start.tls is None:
        return False
    try:
        reason = why_not_this_coordinator((start.bind_host, port), start.tls)
    except TlsConfigError as exc:  # the file changed since this start checked it
        _print_refusal(exc)
        return True
    if reason is None:
        return False
    address = f"{start.bind_host}:{port}"
    err(
        f"agent-coherence-coordinator: the coordinator already on {address} {escape_nonprintable(reason)}. "
        f"{how_to_stop(start.root, address)}, then start again"
    )
    return True


#: What this command's own request raises when the client refuses to send it, or
#: refuses its answer. Each says what to correct.
_CLIENT_REFUSALS = (InsecureTransportRefused, RedirectRefused, TlsConfigError, TlsVerificationFailed)


def _status_body(start: _Start, port: int) -> Mapping[str, object] | None:
    """The ``/status`` body of the coordinator on ``port``, or None when it
    cannot be read: no answer, an error, a body that is not an object, or
    ``server.pid`` naming another port by now. A request the client refuses
    raises one of :data:`_CLIENT_REFUSALS`."""
    try:
        endpoint = command_endpoint(start.root, start.bind_host)
        body = get(endpoint, "/status") if endpoint.port == port else None
    except (CoordinatorUnavailable, urllib.error.HTTPError) as exc:
        logger.info("could not read /status on port %d: %s", port, type(exc).__name__)
        return None
    return body if isinstance(body, dict) else None


def _reject_check_store_misuse(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    """Usage errors (exit 2) for the #345 flags: ``--json`` only shapes the
    check's answer, and the check never combines with a mode that starts or
    stops a coordinator (a "check" that drained grants or spawned would be
    the very side effect a host runs it to avoid)."""
    if args.json and not args.check_store:
        parser.error("--json requires --check-store")
    if not args.check_store:
        return
    for flag, given in (
        ("--prepare-for-migration", args.prepare_for_migration),
        ("--no-detach", args.no_detach),
        ("--_daemonized", args._daemonized),
    ):
        if given:
            parser.error(f"--check-store cannot be combined with {flag}")


def _reject_rotate_secret_misuse(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    """Usage errors (exit 2) for ``--rotate-secret``: it starts and stops
    nothing, so it never combines with a mode that does, nor with the store
    check or its ``--json``."""
    if not args.rotate_secret:
        return
    for flag, given in (
        ("--check-store", args.check_store),
        ("--json", args.json),
        ("--prepare-for-migration", args.prepare_for_migration),
        ("--no-detach", args.no_detach),
        ("--_daemonized", args._daemonized),
    ):
        if given:
            parser.error(f"--rotate-secret cannot be combined with {flag}")


def _reject_advance_epoch_misuse(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    """Usage errors (exit 2) for ``--advance-epoch``: it starts and stops
    nothing, so it never combines with a mode that does, nor with another
    check, and a reason the store would refuse is refused before the store is
    asked."""
    if not args.advance_epoch:
        if args.reason is not None:
            parser.error("--reason requires --advance-epoch")
        return
    for flag, given in (
        ("--check-store", args.check_store),
        ("--rotate-secret", args.rotate_secret),
        ("--prepare-for-migration", args.prepare_for_migration),
        ("--no-detach", args.no_detach),
        ("--_daemonized", args._daemonized),
    ):
        if given:
            parser.error(f"--advance-epoch cannot be combined with {flag}")
    if args.reason is None:
        parser.error("--advance-epoch requires --reason")
    refusal = reason_refusal(args.reason)
    if refusal is not None:
        parser.error(refusal)


def _reject_service_misuse(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    """Usage errors (exit 2) for ``--serve`` and ``--print-unit``: each is a
    mode of its own, needs the workspace named, and has no address or
    certificate to choose."""
    if args.serve and args.print_unit is not None:
        parser.error("--serve cannot be combined with --print-unit")
    if not args.serve and args.print_unit is None:
        return
    mode = "--serve" if args.serve else "--print-unit"
    for flag, given in (
        ("--check-store", args.check_store),
        ("--rotate-secret", args.rotate_secret),
        ("--advance-epoch", args.advance_epoch),
        ("--prepare-for-migration", args.prepare_for_migration),
        ("--no-detach", args.no_detach),
        ("--_daemonized", args._daemonized),
        ("--tls-cert", args.tls_cert is not None),
        ("--tls-key", args.tls_key is not None),
    ):
        if given:
            parser.error(f"{mode} cannot be combined with {flag}")
    if args.bind_host != "127.0.0.1":
        parser.error(f"{mode} serves 127.0.0.1 only")
    if args.root is None:
        parser.error(f"{mode} requires --root")


def _run_print_unit(root: Path, user: str) -> int:
    try:
        unit = render_unit(root, user)
    except UnitRefused as exc:
        err(f"agent-coherence-coordinator: {escape_nonprintable(str(exc))}")
        return 2
    print(unit, end="", flush=True)
    return 0


def _run_rotate_secret(root: Path, *, quiet: bool) -> int:
    """Replace the workspace's key and say where it went, or print why the
    rotation refused or could not confirm that no coordinator kept the old
    key. No line carries a key; the paths in them come from the workspace, so
    they are escaped."""
    try:
        rotate_secret(root)
    except (SecretRotationRefused, SecretRotationUnconfirmed, CoherenceDirRefused) as exc:
        err(f"agent-coherence-coordinator: {escape_nonprintable(str(exc))}")
        return 2
    except OSError as exc:
        err(f"agent-coherence-coordinator: could not write a new key: {escape_nonprintable(str(exc))}")
        return 2
    if not quiet:
        key_file = escape_nonprintable(str(root / ".coherence" / "hook.secret"))
        starts_next = (
            "start the service"
            if runs_as_service(root)
            else "the next Claude Code session starts one, or run agent-coherence-coordinator"
        )
        print(
            f"rotate-secret: wrote a new key to {key_file}; the next coordinator to start "
            f"accepts only the new key ({starts_next})",
            flush=True,
        )
    return 0


def _run_check_store(root: Path, *, as_json: bool, quiet: bool) -> int:
    """#345: answer what a start would do to the store, and exit with the
    outcome's code. ``--json`` always prints its one object (a host parses
    it); the plain line obeys ``--quiet``."""
    result = check_store(root)
    if result.outcome is StoreCheckOutcome.LIVE:
        result = _naming_a_stale_worker(result, root)
    exit_code = _CHECK_STORE_EXIT_CODES[result.outcome]
    if as_json:
        # Two schema-version keys, never a bare ``schema_version``: the
        # build's and the store's must not be readable as each other.
        print(
            json.dumps(
                {
                    "kind": "store_check",
                    "outcome": result.outcome.value,
                    "exit_code": exit_code,
                    "db_path": str(result.db_path),
                    "coordinator_backend": "python",
                    "registry_schema_version": result.expected_version,
                    "store_registry_schema_version": result.found_version,
                    "reason": result.reason,
                    "message": result.message,
                }
            ),
            flush=True,
        )
    elif not quiet:
        # The message carries the store's own text (an object name inside a
        # SQLite error), so it is escaped like any foreign string printed to
        # a terminal; json.dumps above already escapes control characters.
        message = escape_nonprintable(result.message)
        print(f"check-store: {result.outcome.value}: {message}", flush=True)
    return exit_code


def _naming_a_stale_worker(result: StoreCheck, root: Path) -> StoreCheck:
    """``live`` with its message naming the lock holder when that is this
    workspace's coordinator and nothing listens on its port."""
    stale = find_stale_worker(root)
    if stale is None or not stale.confirmed:
        return result
    return dataclasses.replace(
        result,
        message=(
            f"{_stale_worker_text(stale)}. A start fails while it runs, and "
            "--prepare-for-migration ends it. The store was not read: check "
            "again once it has ended to learn what a start would do"
        ),
    )


def _stale_worker_text(stale: StaleWorker) -> str:
    return (
        f"pid {stale.pid}, a coordinator for this workspace, holds the workspace "
        f"lock, but nothing listens on its port {stale.port}. The "
        "--prepare-for-migration of agent-coherence 0.16.1 or earlier leaves a "
        "coordinator in this state"
    )


def _run_prepare_for_migration(
    root: Path, *, quiet: bool, bind_host: str = "127.0.0.1"
) -> int:
    """Drain and stop this workspace's Python coordinator; converts no store.

    Connects to the running coordinator, posts /admin/prepare-for-migration
    with the operator opt-in header, then polls the pid file + TCP probe
    until the port closes and the workspace lock is free, so a start can
    follow. Returns 0 on clean
    shutdown, 0 also when no coordinator was running (idempotent — safe
    to script as a drain step that may or may not find a live
    coordinator), 2 on any error reaching the coordinator.

    A coordinator that keeps the workspace lock with nothing listening on
    its port, as 0.16.1 and earlier stop, is sent SIGTERM once
    :func:`find_stale_worker` confirms it as this workspace's; any other
    lock holder is left running and named, with the manual step.
    """
    import urllib.error as _urlerr

    from ccs.cli._coherence_client import (
        post as _post,
    )

    pid_file = root / ".coherence" / "server.pid"
    if not pid_file.exists():
        if not quiet:
            print("prepare-for-migration: no coordinator running (idempotent no-op)", flush=True)
        return 0

    try:
        endpoint = command_endpoint(root, bind_host)
    except CoordinatorUnavailable as exc:
        # The pid file existed but the coordinator isn't reachable — it
        # may have died uncleanly. Nothing to release in the registry
        # via HTTP; idempotent no-op. A pid file with no port can also be a
        # stop still under way, or one stuck after dropping its port, so the
        # lock decides whether this is clean.
        if not _workspace_lock_released(root, quiet=quiet):
            return 2
        if not quiet:
            print(
                f"prepare-for-migration: coordinator not reachable ({exc}); "
                "treating as clean — nothing to release.",
                flush=True,
            )
        return 0

    try:
        # M-04 / finding #28: use the shared _coherence_client.post() with
        # extra_headers instead of the now-deleted _post_with_operator_header().
        # Uses CLI_HTTP_TIMEOUT_SEC (6.0s) instead of the old hardcoded 5s.
        resp = _post(endpoint, "/admin/prepare-for-migration", {},
                     extra_headers={"Coherence-Local-Operator": "true"})
    except _urlerr.HTTPError as exc:
        err(f"agent-coherence-coordinator: prepare-for-migration HTTP {exc.code}")
        return 2
    except _CLIENT_REFUSALS as exc:
        address = f"{endpoint.host}:{endpoint.port}"
        hint = f". {how_to_stop(root, address)}" if isinstance(exc, TlsVerificationFailed) else ""
        err(f"agent-coherence-coordinator: prepare-for-migration: {escape_nonprintable(str(exc))}{hint}")
        return 2
    except CoordinatorUnavailable as exc:
        plain_http = why_https_failed(root, endpoint)
        if plain_http is not None:
            err(f"agent-coherence-coordinator: prepare-for-migration: {plain_http}")
            return 2
        stale = find_stale_worker(root)
        if stale is not None and stale.confirmed:
            return 0 if _end_stale_worker(root, stale, quiet=quiet) else 2
        # Documented contract: 2 on any error reaching the coordinator.
        # Without this, a refused connection escapes as a traceback (exit 1,
        # colliding with the not-a-git-repo code) and grants stay live.
        err(f"agent-coherence-coordinator: prepare-for-migration: {exc}")
        if stale is not None:
            _refuse_stale_worker(root, stale)
        return 2

    if not resp.get("ok"):
        err(f"agent-coherence-coordinator: prepare-for-migration returned {resp!r}")
        return 2

    released = int(resp.get("released", 0))
    errors = resp.get("errors") or []

    # Poll until the coordinator is no longer TCP-reachable. The server-
    # side schedules shutdown ~100ms after responding, then the in-flight
    # drain + serve_forever exit add a bit more — 5s budget is generous.
    cfg = LifecycleConfig()
    poll_deadline = time.monotonic() + 5.0
    while time.monotonic() < poll_deadline:
        port = _read_port_from_file(pid_file)
        if port is None or not _tcp_probe(port, cfg, bind_host=endpoint.host):
            break
        time.sleep(0.1)
    else:
        err(
            "agent-coherence-coordinator: prepare-for-migration: "
            "coordinator failed to shut down within 5s after release"
        )
        return 2

    if not _workspace_lock_released(root, quiet=quiet):
        return 2

    if not quiet:
        print(
            f"prepare-for-migration: released {released} grant(s); "
            f"coordinator shutdown clean.",
            flush=True,
        )
        if errors:
            print(f"  errors: {errors}", flush=True)
    return 0


#: How long prepare-for-migration waits, after the port closes, for the
#: coordinator to give up the workspace lock: its in-flight drain, watchdog and
#: store close come first, so this sits well above their own limits.
_LOCK_RELEASE_TIMEOUT_SEC = 15.0


def _workspace_lock_released(root: Path, *, quiet: bool) -> bool:
    """Whether the workspace lock was confirmed free within
    :data:`_LOCK_RELEASE_TIMEOUT_SEC`; when not, says why on stderr. A closed
    port does not show it: a coordinator can stop serving and keep the lock,
    and then no start can follow it (#510). A probe that cannot tell is not a
    free lock, so it is no clean stop either."""
    held = _workspace_lock_after_wait(root)
    if held is False:
        return True
    stale = find_stale_worker(root) if held else None
    if stale is not None and stale.confirmed:
        return _end_stale_worker(root, stale, quiet=quiet)
    _report_lock_still_held(held)
    if stale is not None:
        _refuse_stale_worker(root, stale)
    return False


def _report_lock_still_held(held: bool | None) -> None:
    cause = (
        "still holds the workspace lock" if held
        else "left a workspace lock that could not be checked"
    )
    err(
        f"agent-coherence-coordinator: prepare-for-migration: the coordinator "
        f"{cause} after {_LOCK_RELEASE_TIMEOUT_SEC:.0f}s, so no coordinator "
        "can be confirmed to start here yet"
    )


def _end_stale_worker(root: Path, stale: StaleWorker, *, quiet: bool) -> bool:
    """Send SIGTERM to a coordinator :func:`find_stale_worker` confirmed, and
    whether the workspace lock was free within :data:`_LOCK_RELEASE_TIMEOUT_SEC`.

    SIGTERM is enough: only ``--serve`` installs a handler for it, one that stops
    the coordinator and exits, so the process ends and the kernel frees its lock. Its store is already closed,
    and SQLite keeps every committed write across the end of a process.
    :func:`end_stale_worker` pins the process and checks it again before the
    signal, so a process that took its pid in between is left alone."""
    refusal = end_stale_worker(root, stale.pid)
    if refusal is not None:
        _refuse_stale_worker(root, dataclasses.replace(stale, refusal=refusal))
        return False
    held = _workspace_lock_after_wait(root)
    if held is not False:
        _report_lock_still_held(held)
        return False
    if not quiet:
        print(
            f"prepare-for-migration: ended pid {stale.pid}, a coordinator for this "
            f"workspace that held the workspace lock with nothing listening on its "
            f"port {stale.port}; the workspace lock is free.",
            flush=True,
        )
    return True


def _refuse_stale_worker(root: Path, stale: StaleWorker) -> None:
    pid = stale.pid
    worker = f"-m ccs.cli.coherence_coordinator --_daemonized --root {root}"
    err(
        escape_nonprintable(
            f"agent-coherence-coordinator: prepare-for-migration: server.pid names "
            f"pid {pid} with port {stale.port} while the workspace lock is held; not "
            f"ending it: {stale.refusal}. If `ps -p {pid} -o command=` shows {worker}, "
            f"end it with `kill {pid}` and run this command again."
        )
    )


def _workspace_lock_after_wait(root: Path) -> bool | None:
    """:func:`workspace_lock_held` once it reads False, or as it last read
    when :data:`_LOCK_RELEASE_TIMEOUT_SEC` runs out."""
    deadline = time.monotonic() + _LOCK_RELEASE_TIMEOUT_SEC
    while (held := workspace_lock_held(root)) is not False:
        if time.monotonic() >= deadline:
            return held
        time.sleep(0.1)
    return False


def _run_daemonized(root: Path, *, bind_host: str = "127.0.0.1", tls: TlsServerConfig | None = None) -> int:
    """Internal worker — called via ``--_daemonized``. Run the coordinator
    and block until its stop sequence ends: stop_coordinator, the
    idle shutdown or a migration request."""
    try:
        port = ensure_coordinator(root, bind_host=bind_host, tls=tls)
    except (CoherenceDirRefused, StoreHeldError) as exc:
        # A link made after main's check. Spawned detached, this line goes to
        # /dev/null and the parent reports its timeout; run directly, it shows.
        return _print_refusal(exc)
    except (BackendBindRefused, TlsConfigError) as exc:
        # Spawned detached, the parent prints the record once this exits.
        _record_start_refusal(root, exc)
        return _print_refusal(exc)
    if port == -1:
        return 2

    # Block the main thread so the daemon HTTP/sweep/idle threads stay
    # alive. KP-7: use the public wait_for_shutdown API rather than
    # reaching into lifecycle._SPAWNED_REGISTRY + entry.shutdown_done.
    # The wait blocks until idle-shutdown completes, stop_coordinator
    # fires, or the shutdown sequence aborts.
    from ccs.adapters.claude_code.lifecycle import (
        wait_for_shutdown,
    )
    try:
        wait_for_shutdown(root)
    except KeyboardInterrupt:
        stop_coordinator(root)
    return 0


def _spawn_detached(
    root: Path, *, quiet: bool, bind_host: str = "127.0.0.1", tls: TlsServerConfig | None = None
) -> int:
    """Spawn a detached child running the daemonized worker, then poll
    the port file until the child writes it (or timeout)."""
    # Use subprocess.Popen with start_new_session=True so the child runs
    # in its own process group and survives the parent's exit. stdio
    # redirected to /dev/null so the child doesn't keep the parent's
    # terminal busy.
    try:
        # The handle is kept: the wait reads the worker's exit.
        child = subprocess.Popen(
            [
                sys.executable, "-m", "ccs.cli.coherence_coordinator",
                "--_daemonized", "--root", str(root), "--bind-host", bind_host,
                *([] if tls is None else ["--tls-cert", tls.cert_file, "--tls-key", tls.key_file]),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
        )
    except OSError as exc:
        err(f"agent-coherence-coordinator: could not spawn detached worker: {exc}")
        return 2

    exit_code = _await_detached_port(_Start(root, bind_host, quiet, tls), child)
    if exit_code is not None:
        return exit_code

    # The worker's stderr is /dev/null: name a store it could not open (#453).
    if store_is_held(root):
        db_path = escape_nonprintable(str(root / ".coherence" / "state.db"))
        err(
            f"agent-coherence-coordinator: {db_path} is open for writing by another "
            "handle (a script, or a coordinator still closing), so no coordinator "
            "could start; start again once it closes"
        )
        return 2
    err(
        "agent-coherence-coordinator: detached worker did not become reachable "
        f"within {_DETACH_PORT_WAIT_TIMEOUT_SEC:.0f}s"
    )
    return 2


def _await_detached_port(start: _Start, child: subprocess.Popen[bytes]) -> int | None:
    """Wait for the detached worker's coordinator to answer; its exit code, or
    None when the wait runs out. Until the worker holds the workspace lock,
    ``server.pid`` may still name a coordinator that exited, whose port
    another process can hold (#503), so only a running coordinator counts.

    Each turn reads the port before it asks whether the worker exited. Only
    a worker that exited nonzero and left a refusal record carrying its pid
    ends the wait early: one that lost a start race to a sibling exits
    nonzero with no record while the sibling's port is about to appear."""
    deadline = time.monotonic() + _DETACH_PORT_WAIT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        exit_code = _detached_wait_turn(start, child)
        if exit_code is not None:
            return exit_code
        time.sleep(_DETACH_PORT_WAIT_INTERVAL_SEC)
    return None


def _detached_wait_turn(start: _Start, child: subprocess.Popen[bytes]) -> int | None:
    """One turn of the wait: the exit code that ends it, or None."""
    port = _running_port(start, start.bind_host)
    if port is not None:
        return _report_port(start, port)
    # A routed bind can never converge while a loopback-bound
    # coordinator holds the workspace flock: the child joins it via
    # the loser path and exits without binding the routed host.
    # Name the mismatch now instead of stalling out the window.
    if not is_loopback_host(start.bind_host):
        port = _running_port(start, "127.0.0.1")
        if port is not None:
            err(
                "agent-coherence-coordinator: a coordinator for this "
                f"workspace is already running on 127.0.0.1:{port}; stop "
                f"it before re-binding to {start.bind_host}"
            )
            return 2
    return _worker_exit_code(start, child)


def _worker_exit_code(start: _Start, child: subprocess.Popen[bytes]) -> int | None:
    """What the worker's exit decides: 2 for a worker that exited nonzero
    and recorded its refusal, which is printed; a worker that exited 0
    joined a coordinator another start runs, so the port is read once more
    and reported if it answers. Otherwise None: the wait goes on."""
    returncode = child.poll()
    if returncode is None:
        return None
    if returncode == 0:
        port = _running_port(start, start.bind_host)
        return None if port is None else _report_port(start, port)
    refusal = _recorded_refusal(start.root, child.pid)
    if refusal is None:
        return None
    err(f"agent-coherence-coordinator: {escape_nonprintable(refusal)}")
    return 2


def _running_port(start: _Start, bind_host: str) -> int | None:
    pid_file = start.root / ".coherence" / "server.pid"
    return running_coordinator_port(pid_file, LifecycleConfig(), bind_host=bind_host)


def _record_start_refusal(root: Path, refusal: Exception) -> None:
    """Leave ``refusal`` for the parent that spawned this worker, whose
    stderr is /dev/null: this process's pid and the escaped message on one
    line. The message carries no URL and no key. Best effort: without a record the
    parent reports its wait running out, as before."""
    line = f"{os.getpid()} {escape_nonprintable(str(refusal))}\n"
    try:
        # Created on a workspace's first start, and never written through a
        # .coherence linked since the start checked it.
        _ensure_coherence_dir(root)
        _replace_private_file(root / ".coherence", _START_REFUSAL_NAME, line.encode())
    except (CoherenceDirRefused, OSError) as exc:
        logger.warning("could not record the start's refusal for its parent: %s", exc)


def _replace_private_file(directory: Path, name: str, data: bytes) -> None:
    """Write ``data`` at ``directory / name``, mode 0600, through a private
    temporary file renamed into place: a reader sees the old file or the whole
    new one, and a link at either name is never followed."""
    temporary = directory / f"{name}.{secrets.token_hex(8)}.tmp"
    fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.replace(temporary, directory / name)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise


def _recorded_refusal(root: Path, pid: int) -> str | None:
    """The message the worker with ``pid`` recorded, or None: no record, one
    that is not a regular file this user can read, or another process's."""
    read = read_state_file(root / ".coherence", _START_REFUSAL_NAME, max_bytes=_START_REFUSAL_MAX_BYTES)
    if read.status is not ReadStatus.READ or read.data is None:
        return None
    recorded_pid, _, message = read.data.decode("utf-8", errors="replace").rstrip("\n").partition(" ")
    return message if recorded_pid == str(pid) and message else None


if __name__ == "__main__":
    raise SystemExit(main())
