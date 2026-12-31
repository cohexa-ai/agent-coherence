# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The mark of a workspace whose coordinator runs as a service.

A client that finds no coordinator starts one. Beside a service that is a
fault: while the service restarts, the first client to come starts a
coordinator inside its own process and takes the workspace lock, and the
service cannot start again until that process ends.

So a coordinator started with ``agent-coherence-coordinator --serve`` leaves
``.coherence/service`` before it takes its first request. While the file is
there, only another ``--serve`` starts a coordinator in the workspace; a client
joins a running one, or is told that the service is down. The file outlives the
service on purpose: a stop, a crash and a reboot are the times it is for.
Deleting it lets clients start coordinators again.

What the file says is for a person. Only its presence is read.

Standard library only.
"""

from __future__ import annotations

import contextlib
import os
import secrets
from pathlib import Path

SERVICE_MARK_NAME = "service"

_MARK_TEXT = (
    b"The coordinator of this workspace runs as a service (agent-coherence-coordinator --serve).\n"
    b"While this file is here, clients start no coordinator of their own.\n"
    b"Delete it to let them, once the service is stopped and disabled.\n"
)


def runs_as_service(root: Path) -> bool:
    """Whether the coordinator of ``root``'s workspace is started as a service,
    whether or not it runs now."""
    return os.path.lexists(root / ".coherence" / SERVICE_MARK_NAME)


def write_service_mark(coherence_dir: Path) -> None:
    """Leave the mark, mode 0600, through a private temporary file renamed into
    place, so a link at the name is replaced and not followed. The caller holds
    the workspace lock."""
    temporary = coherence_dir / f"{SERVICE_MARK_NAME}.{secrets.token_hex(8)}.tmp"
    fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(_MARK_TEXT)
        os.replace(temporary, coherence_dir / SERVICE_MARK_NAME)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise


def service_is_down(root: Path) -> str:
    """What a client that found no coordinator in a marked workspace is told."""
    return (
        "the coordinator of this workspace runs as a service, and it does not answer; start the service. "
        f"No client starts a coordinator here while {root / '.coherence' / SERVICE_MARK_NAME} exists"
    )
