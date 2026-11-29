"""Vocabulary for the commit-landing guard (#670).

A compare-and-swap commit is recorded before its bytes replace the file. While
that gap is open a plain write from another session would be overwritten by the
commit's rename. The coordinator marks the gap in memory and clears it when the
file's identity changes or the bound below passes.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from pathlib import Path

#: How long a commit-landing mark refuses plain writes. The coordinator keeps no
#: durable record that a commit failed to land (a crash between the recorded
#: commit and the rename leaves none), so without a bound a file whose commit
#: never reached disk would refuse plain writes forever. After it, a plain write
#: heals the file.
COMMIT_LANDING_TTL_SEC = 60.0

#: ``(st_dev, st_ino, st_size, st_mtime_ns)`` from ``os.lstat``.
FileIdentity = tuple[int, int, int, int]


@dataclass(frozen=True)
class FileProbe:
    """What the file at a path looked like at one moment.

    ``identity`` is ``None`` when the path did not exist. Equality compares the
    identity only: ``taken_at`` (``time.monotonic()``) says when the probe was
    taken, so a caller can tell a probe taken before a mark was set from one
    taken after it.
    """

    identity: FileIdentity | None
    taken_at: float = field(compare=False)

    @property
    def is_absent(self) -> bool:
        return self.identity is None


@dataclass(frozen=True)
class ProbeFailed:
    """What stands in for a :class:`FileProbe` when probing the file raised.
    It shows nothing: an editor's failed probe keeps a mark in force, and a
    committer's failed probe leaves a mark no probe can lift."""


def probe_file(path: str | os.PathLike[str]) -> FileProbe:
    """Probe ``path`` without following a final symlink. A missing path (or one
    under a non-directory) is absent; any other OS error propagates, because a
    probe that cannot see the file must not pass for one that saw nothing."""
    # Stamped before the read, so the stamp is never later than the file the
    # probe shows. A stamp taken after a slow read could postdate a mark set
    # while the read ran and pass the probe off as able to show that mark's
    # commit landing.
    taken_at = time.monotonic()
    try:
        st = os.lstat(Path(path))
    except (FileNotFoundError, NotADirectoryError):
        return FileProbe(identity=None, taken_at=taken_at)
    return FileProbe(identity=(st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns), taken_at=taken_at)
