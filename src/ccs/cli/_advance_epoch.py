# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator --advance-epoch``: raise the coordinator epoch
of one workspace's tenant in the Postgres store it is pinned to, and say what
that does. It starts and stops nothing.

The tenant and the store come from the workspace's own pin, never from the
command line: bound to another store, the registry would start a number there
for a tenant that store does not know, and an advance of it would succeed.
"""

from __future__ import annotations

import contextlib
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

from ccs.adapters.claude_code.backend_pin import pinned_plan, settle_store
from ccs.adapters.claude_code.state_dir import check_coherence_dir
from ccs.cli._coherence_client import err, escape_nonprintable
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    REGISTRY_SCHEMA_ENV,
    REGISTRY_URL_ENV,
    RegistryArguments,
    open_selected_registry,
    read_backend_selection,
    store_faults,
)
from ccs.core.exceptions import (
    BIND_CAUSE_CONFIG,
    BackendBindRefused,
    CasIndeterminate,
    CasRetryable,
    CoherenceDirRefused,
)

if TYPE_CHECKING:
    from ccs.coordinator.postgres._epoch import StoreDescription
    from ccs.coordinator.postgres.registry import PostgresArtifactRegistry

_PROGRAM = "agent-coherence-coordinator"
#: The exit codes of this mode, fixed once released.
ADVANCED, NOT_ADVANCED, CANNOT_TELL = 0, 2, 3

_NO_PIN = (
    "this workspace has no Postgres pin, so no coordinator has served it from Postgres and there is no "
    "coordinator epoch to advance; a workspace on SQLite keeps none"
)
_NO_URL = (
    f"this workspace is pinned to Postgres, and {REGISTRY_URL_ENV} is not set: set {REGISTRY_URL_ENV} and "
    f"{REGISTRY_SCHEMA_ENV} as its coordinator has them"
)
_WHAT_IT_DOES = """\
Every remote client has to read again before it writes. A client on the
coordinator's own machine names no number, so an advance does not stop it.

After a restore, advance once before any coordinator starts on the copy. A copy
keeps the store id of its original, so this command cannot tell the two apart:
check that the server and the database printed above are the copy's. One
advance is not enough when the store's clock was set back, when it runs behind
the clock of the old server, or when the epoch had been advanced more often
than once a second. In those cases wait until the store's clock is past the
time of the old server's last advance, then advance again. A client refused
with cas_unissuable is a sign of such a case: it names a number above the
store's. That no client is refused that way proves nothing."""


class _Target(NamedTuple):
    """The bound store, and the schema and the tenant the advance is for."""

    registry: PostgresArtifactRegistry
    schema: str
    tenant: str


def reason_refusal(reason: str) -> str | None:
    """Why the store or a terminal could not take ``reason``, or None. The
    text never repeats it. The reason stays in the store's history, which an
    administrator prints, so it has to be one line of printable text."""
    from ccs.coordinator.postgres._epoch import require_reason  # noqa: PLC0415 - only this mode needs the binding

    try:
        require_reason(reason)
    except ValueError as exc:
        return str(exc)
    return None if reason.isprintable() else "the reason must be one line of printable text"


def run_advance_epoch(root: Path, reason: str, *, quiet: bool) -> int:
    """Advance the epoch of ``root``'s tenant and return the exit code:
    :data:`ADVANCED`, :data:`NOT_ADVANCED` when it is certain that no epoch
    was advanced, or :data:`CANNOT_TELL`."""
    try:
        check_coherence_dir(root)
        target = _open_pinned_store(root)
    except (BackendBindRefused, CoherenceDirRefused) as exc:
        return _not_advanced(str(exc))
    with contextlib.closing(target.registry):
        return _advance(target, reason, quiet=quiet)


def _open_pinned_store(root: Path) -> _Target:
    """The store the workspace's pin names, bound under the pin's tenant, or
    :class:`BackendBindRefused`. It makes the two checks a start makes: the
    pin was written here, and the bound store is the one it records."""
    plan = pinned_plan(root)
    if plan is None:
        raise BackendBindRefused(BIND_CAUSE_CONFIG, _NO_PIN)
    selection = read_backend_selection()
    if selection.kind != POSTGRES_BACKEND:
        raise BackendBindRefused(BIND_CAUSE_CONFIG, _NO_URL)
    registry = open_selected_registry(selection, RegistryArguments(root / ".coherence" / "state.db"), plan.tenant)
    try:
        settle_store(root, plan, getattr(registry, "store_incarnation", None))
    except BaseException:
        registry.close()
        raise
    return _Target(registry, selection.schema, plan.tenant)


def _advance(target: _Target, reason: str, *, quiet: bool) -> int:
    before = target.registry.coordinator_epoch
    try:
        after = target.registry.advance_epoch(reason)
    except CasRetryable as exc:
        return _not_in_time(target, exc.cause)
    except CasIndeterminate:
        err(
            f"{_PROGRAM}: cannot tell whether the coordinator epoch was advanced: the store's answer was lost. "
            f"It was {before}. Run the command again: a second advance only raises it further"
        )
        return CANNOT_TELL
    except store_faults() as exc:
        return _after_a_fault(exc)
    _report(target, (before, after), quiet=quiet)
    return ADVANCED


def _after_a_fault(exc: Exception) -> int:
    """The server undid what it answered with an error, so nothing was
    advanced, except where the binding says that the advance was made."""
    from ccs.coordinator.postgres._wire import AdvanceStillBehind  # noqa: PLC0415 - as in reason_refusal

    if not isinstance(exc, AdvanceStillBehind):
        return _not_advanced(str(exc))
    err(f"{_PROGRAM}: cannot confirm the advance: {escape_nonprintable(str(exc))}")
    return CANNOT_TELL


def _report(target: _Target, numbers: tuple[str, str], *, quiet: bool) -> None:
    """Say what was done. The advance is made by then, so output that cannot
    be written must not end the command as if it were not."""
    before, after = numbers
    where = _describe(target)
    try:
        if not quiet:
            _print_advance(before, after, where)
        _warn_about_the_clock(after, where)
    except (OSError, UnicodeEncodeError):
        with contextlib.suppress(OSError):  # a stream that is no file has nothing to flush at the end
            os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        with contextlib.suppress(OSError):
            err(f"{_PROGRAM}: advanced from {before} to {after}, and the rest could not be printed")


def _not_advanced(why: str) -> int:
    """Print why nothing changed, on one line; a path in it comes from the
    workspace, so it is escaped."""
    err(f"{_PROGRAM}: not advanced: {escape_nonprintable(why)}")
    return NOT_ADVANCED


def _not_in_time(target: _Target, cause: str) -> int:
    """The store undid the call, or never got it. What usually holds an
    advance up is a transaction left open that holds the same lock."""
    from ccs.coordinator.postgres._epoch import epoch_lock_holders_query  # noqa: PLC0415 - as in reason_refusal

    code = _not_advanced(
        f"the store did not make the advance in time (cause {cause}), and nothing changed. Run the command again. "
        "If it fails again, this shows an administrator the sessions that hold the lock an advance waits for:"
    )
    err(epoch_lock_holders_query(target.schema, target.tenant))
    return code


def _describe(target: _Target) -> StoreDescription | None:
    """The store's names and clock, or None when it could not be read: the
    advance is made by then, so a failure here takes nothing back."""
    try:
        return target.registry.describe_store()
    except store_faults():
        return None


def _print_advance(before: str, after: str, where: StoreDescription | None) -> None:
    print(f"advance-epoch: the coordinator epoch went from {before} to {after}")
    if where is not None:
        names = f"server {where.server}, database {where.database}, schema {where.schema}, login {where.login}"
        print(escape_nonprintable(f"{names}, store clock {where.clock}"))
    print(f"\n{_WHAT_IT_DOES}", flush=True)


def _warn_about_the_clock(after: str, where: StoreDescription | None) -> None:
    """Say when the new number was counted on from the old one: the clock is
    not past the numbers the store holds, so after a restore it need not be
    past those given out since the copy was taken either."""
    if where is None:
        err(
            f"{_PROGRAM}: the store could not be read after the advance, so this cannot tell whether {after} is "
            "above the store's clock"
        )
    elif int(after) > where.clock:
        err(
            f"{_PROGRAM}: {after} is above the store's clock, {where.clock}, so it was counted on from the old "
            "number. After a restore, one advance is not enough: wait and advance again, as described for a "
            "clock that is behind"
        )
