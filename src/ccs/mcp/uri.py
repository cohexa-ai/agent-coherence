# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""URI→coordinator-key validation for the stale-write-guard-fs server.

Client tools pass an opaque path string; this module turns it into a SAFE
workspace-relative coordinator key BEFORE it reaches ``CoherentVolume``. It:

- reuses the coordinator's authoritative :func:`validate_path` (control chars,
  backslash, length, ``..``, leading ``/``) so the server and coordinator agree;
- reuses :func:`policy._normalize_relative` (``removeprefix`` — NEVER ``lstrip``;
  an ``lstrip`` slip silently untracks dotfiles like ``.env``);
- canonicalises repeated slashes via posix normalisation;
- rejects every path with a ``.coherence`` component, at any depth — the
  coordinator's SQLite state, PID/port file, hook secret, and policy YAMLs are
  an info-disclosure surface, not a user artifact, and one below the root is
  another coordinator's (matched case-insensitively; the dir is always
  literally ``.coherence`` and a case-variant maps to it on a case-insensitive
  filesystem);
- rejects path/symlink escapes via realpath containment, and a symlink whose
  resolved name falls under ``.coherence/**`` by the same case-insensitive rule;
- rejects a regular file with more than one name that is another name, made
  by a hard link, for a file directly inside the state directory, with the
  volume's own refusal text.

These checks name the path as it stands when the tool is called. The volume
applies the state-directory rule again to the path it resolves itself, and
opens that resolved path from the root one directory at a time without
following a link, so a link put on the path after the volume's resolve is
refused rather than followed, a directory that is the state directory is
refused under any name, and a file that is another name for a state file is
refused on the descriptor the volume opened. The tool answers such a refusal
as ``invalid_path`` too. A link that appears before the volume's resolve is followed by it, like
any link the caller's path spells: one that leads into ``.coherence`` is
refused by the name rule, and one that leads out of the root is refused as
outside it.
"""

from __future__ import annotations

import errno
import os
import stat
from pathlib import Path

from ccs.adapters.claude_code.coordinator_server import validate_path
from ccs.adapters.claude_code.policy import _normalize_relative
from ccs.adapters.claude_code.state_dir import STATE_DIR_NAME, is_state_name, refuse_state_file_link
from ccs.core.exceptions import WorkspacePathRefused


class UriValidationError(ValueError):
    """A client URI failed validation (traversal, absolute, control chars,
    ``.coherence`` state, or a path/symlink escape).

    A client-INPUT error, NOT a coherence deny — the tool layer maps it to a
    non-deny tool error, never to ``stale_view``.
    """


def validate_uri(uri: object, *, root: Path) -> str:
    """Validate a client URI into a workspace-relative coordinator key.

    Returns the normalised relative key on success; raises
    :class:`UriValidationError` on any unsafe input.
    """
    # 1. The coordinator's authoritative string checks (control chars, backslash,
    #    length, leading '/', '..'). Reused so server and coordinator never drift.
    reason = validate_path(uri)
    if reason is not None:
        raise UriValidationError(reason)
    assert isinstance(uri, str)  # validate_path guarantees a non-empty str here

    # 2. Normalise: strip a leading './' (removeprefix), reject absolute / '..'.
    normalized = _normalize_relative(uri)
    if normalized is None:
        raise UriValidationError("path is absolute, empty, or contains '..'")

    # 3. Canonicalise repeated/trailing slashes so the coordinator key is stable
    #    and matches what the adapter's `_to_relative` would track.
    key = Path(normalized).as_posix()

    # 4. Reject the coordinator's own state directory (info-disclosure surface).
    if _targets_coherence_state(key):
        raise UriValidationError("path targets coordinator state (.coherence/**) and is not a user artifact")

    # 5. Reject path/symlink escapes: realpath resolves intermediate + final-
    #    component symlinks; a target resolving outside root escapes the guard.
    root_real, target_real = _reject_path_escape(root, key)
    _reject_state_file_link(root_real, target_real)
    return key


def resolve_link_key(key: str, *, root: Path) -> str:
    """The key of the file ``key`` names once every link in it is followed,
    relative to the real root: the name a ``CoherentVolume`` read asks the
    coordinator about, since the volume resolves a path the same way first.

    ``key`` is one :func:`validate_uri` returned. A link that loops is
    refused, on every Python version alike, and the resolved key is validated
    again, since the name a link leads to is not the name the client sent.
    """
    root_real = os.path.realpath(root)
    target = os.path.realpath(os.path.join(root_real, key))
    _refuse_link_loop(target)
    try:
        resolved = Path(target).relative_to(root_real)
    except ValueError:
        raise UriValidationError("path escapes the workspace root (traversal or symlink)") from None
    return validate_uri(resolved.as_posix(), root=Path(root_real))


def _refuse_link_loop(target: str) -> None:
    """A non-strict ``realpath`` stops at a link that loops instead of raising
    (``Path.resolve`` raises on some versions), so the loop shows only when
    the result is followed."""
    try:
        os.stat(target)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise UriValidationError("path is a symlink loop") from None


def _targets_coherence_state(key: str) -> bool:
    return is_state_name(key)


def _reject_path_escape(root: Path, key: str) -> tuple[str, str]:
    """Returns the real root and target, so the next check looks at the file
    this one resolved."""
    root_real = os.path.realpath(root)
    target_real = os.path.realpath(Path(root) / key)
    if not _is_within(target_real, root_real):
        raise UriValidationError("path escapes the workspace root (traversal or symlink)")
    # The string-level .coherence check (_targets_coherence_state) inspects the
    # KEY; a symlink whose target RESOLVES into .coherence (e.g. `data` ->
    # `.coherence`) has parts[0] == "data" (passes that check) and stays within
    # root (passes containment). Re-check the RESOLVED path so coordinator state
    # (state.db, hook.secret, server.pid, *.yaml) can never be read through a
    # symlink, even by a sandboxed agent that cannot reach .coherence directly.
    # The resolved name is held to the key's own rule as well: realpath keeps
    # the letter case a link spells, and a case-insensitive disk maps every
    # spelling of .coherence to the one directory, whether or not it exists yet.
    coherence_real = os.path.realpath(os.path.join(root_real, STATE_DIR_NAME))
    resolved_key = Path(target_real).relative_to(root_real).as_posix()
    if _is_within(target_real, coherence_real) or _targets_coherence_state(resolved_key):
        raise UriValidationError(
            "path resolves into coordinator state (.coherence/**) via a symlink"
        )
    return root_real, target_real


def _reject_state_file_link(root_real: str, target_real: str) -> None:
    """A regular file with more than one name is compared with the state
    directory's entries; the volume compares the file it opens again. A file
    that is not there yet, or cannot be looked at, is left to the volume."""
    try:
        info = os.lstat(target_real)
    except OSError:
        return
    if not stat.S_ISREG(info.st_mode) or info.st_nlink == 1:
        return
    refusal = _state_file_link_refusal(Path(root_real), info)
    if refusal is not None:
        raise UriValidationError(refusal)


def _state_file_link_refusal(root: Path, info: os.stat_result) -> str | None:
    try:
        refuse_state_file_link(root, info)
    except WorkspacePathRefused as refused:
        return str(refused)
    return None


def _is_within(candidate: str, root: str) -> bool:
    try:
        Path(candidate).relative_to(root)
        return True
    except ValueError:
        return False
