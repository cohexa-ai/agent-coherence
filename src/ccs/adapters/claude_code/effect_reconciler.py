"""The workspace's effect reconciler: the one identity that settles
effect-outcome records while one is named.

``.coherence/effect-reconciler.json`` names it, and every coordinator start
reads the file again. The file is the only source: never an environment
variable or a flag, because the first caller spawns the coordinator and its
environment would then decide who may settle.

No file names no reconciler. A file a start cannot read as exactly one
reconciler refuses the start (:class:`CoherenceDirRefused`, kind
``effect_reconciler_invalid``) and is never read as naming none, which would
let each key's owner settle it. The refusal names the file and its one form,
never what the file holds.

The identity is a caller principal's session-level identity, the version-5
UUID the principal verifies, written dashed and lowercase. A raw session id
(a version-4 UUID) is refused, so the start says which verb prints the
identity to write.
"""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

from ccs.adapters.claude_code.backend_pin import strict_json_object
from ccs.adapters.claude_code.regular_file import ReadStatus, RegularFileRead, read_state_file
from ccs.adapters.claude_code.state_dir import state_file_link_refusal
from ccs.core.exceptions import (
    COHERENCE_LINK_KIND,
    EFFECT_RECONCILER_INVALID_KIND,
    CoherenceDirRefused,
)

EFFECT_RECONCILER_FILE_NAME = "effect-reconciler.json"
EFFECT_RECONCILER_FORMAT = 1
#: Far above the one line the file holds (about 70 bytes), so a file past it
#: is not that line, and is refused unread.
EFFECT_RECONCILER_MAX_BYTES = 256

_FORM = '{"format": 1, "reconciler": "<identity>"}'
_FIELDS = frozenset({"format", "reconciler"})
_IDENTITY_VERSION = 5

_NOT_THE_FORM = "it is not in the form this release reads"
_WHY_UNREAD: dict[ReadStatus, str] = {
    ReadStatus.NOT_REGULAR: "it is not a regular file",
    ReadStatus.TOO_LARGE: f"it is larger than {EFFECT_RECONCILER_MAX_BYTES} bytes",
    ReadStatus.UNREADABLE: "it could not be read",
}


def effect_reconciler_path(coordinator_root: Path) -> Path:
    """Where ``coordinator_root``'s reconciler file lives."""
    return Path(coordinator_root) / ".coherence" / EFFECT_RECONCILER_FILE_NAME


def read_effect_reconciler(coordinator_root: Path) -> UUID | None:
    """The identity ``coordinator_root``'s reconciler file names, ``None``
    when there is no file, or :class:`CoherenceDirRefused`: kind
    ``coherence_link`` for a link at its name (never followed), else
    ``effect_reconciler_invalid``."""
    path = effect_reconciler_path(coordinator_root)
    read = read_state_file(path.parent, path.name, max_bytes=EFFECT_RECONCILER_MAX_BYTES)
    if read.status is ReadStatus.ABSENT:
        return None
    if read.status is ReadStatus.LINK:
        raise CoherenceDirRefused(COHERENCE_LINK_KIND, str(read.path), state_file_link_refusal(read.path, path.parent))
    identity = _identity_in(read)
    if identity is None:
        raise CoherenceDirRefused(EFFECT_RECONCILER_INVALID_KIND, str(path), _refusal(path, _why(read)))
    return identity


def _identity_in(read: RegularFileRead) -> UUID | None:
    """The identity a read file holds in the file's one form, or ``None``."""
    fields = strict_json_object(read.data) if read.status is ReadStatus.READ else None
    if fields is None or set(fields) != _FIELDS:
        return None
    # JSON true and 1.0 both compare equal to 1: only an integer is a format.
    if type(fields["format"]) is not int or fields["format"] != EFFECT_RECONCILER_FORMAT:
        return None
    return _canonical_identity(fields["reconciler"])


def _canonical_identity(text: object) -> UUID | None:
    """``text`` as a version-5 UUID written dashed and lowercase, or ``None``."""
    if not isinstance(text, str):
        return None
    try:
        identity = UUID(text)
    except ValueError:
        return None
    return identity if str(identity) == text and identity.version == _IDENTITY_VERSION else None


def _why(read: RegularFileRead) -> str:
    return _WHY_UNREAD.get(read.status, _NOT_THE_FORM)


def _refusal(path: Path, why: str) -> str:
    return (
        f"refusing {path}: {why}, so no coordinator starts. It must hold exactly {_FORM}, the identity "
        "being the one agent-coherence-effect-identity prints for the reconciler's session; write that, "
        "or remove the file to name no reconciler."
    )
