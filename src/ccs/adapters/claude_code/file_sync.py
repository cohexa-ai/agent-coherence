# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Put a file's bytes, and a directory's entries, on stable storage.

The first write of ``.coherence/hook.secret`` and a key rotation both use
these helpers, so a test that patches one of them here reaches every call.
Every client imports the key code, so this module imports, and its callers
import, on a platform without ``fcntl``.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows has no fcntl
    fcntl = None  # type: ignore[assignment]


def write_all(fd: int, payload: bytes) -> None:
    written = 0
    while written < len(payload):
        written += os.write(fd, payload[written:])


def sync_directory(directory: Path) -> None:
    """Sync ``directory``'s entries to stable storage. A platform without
    ``O_DIRECTORY`` cannot open a directory this way, so nothing is opened."""
    directory_flag = getattr(os, "O_DIRECTORY", 0)
    if not directory_flag:
        return
    fd = os.open(directory, os.O_RDONLY | directory_flag | getattr(os, "O_CLOEXEC", 0))
    try:
        flush_to_disk(fd)
    finally:
        os.close(fd)


def flush_to_disk(fd: int) -> None:
    """Sync ``fd`` to stable storage. On macOS ``fsync`` leaves the data in
    the drive's cache, where a power loss can still lose it; ``F_FULLFSYNC``
    flushes it, and a volume that refuses it gets ``fsync``."""
    if sys.platform == "darwin" and _full_fsync(fd):
        return
    os.fsync(fd)


def _full_fsync(fd: int) -> bool:
    try:
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
    except OSError:
        return False
    return True
