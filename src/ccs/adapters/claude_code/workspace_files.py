# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Read, stage, replace and remove a workspace file without following a link.

A volume resolves a caller's path through its links once, to a name relative
to the workspace root. Every open here walks that name from the root one
directory at a time, each opened relative to the one before with
``O_NOFOLLOW``:

- a link at any component is refused (``link_on_path``): the resolve already
  followed every link the caller's path spelled;
- a directory that is the state directory (``.coherence`` at the root, its own
  link followed) is refused (``coordinator_state``), whatever name reaches it;
- a name with any component that names a state directory (``.coherence`` at
  any depth, in any letter case) is refused before anything is opened;
- a file read that is another name, made by a hard link, for a file
  directly inside the state directory is refused on the descriptor the read
  opened (``state_file_link``), and so is one that cannot be shown not to
  be; a file shown to have a single name is never compared;
- the root itself names no file: ``IsADirectoryError``, as opening it would
  answer.

A link is told by ``lstat``, never by the errno of the failed open: macOS
answers ENOTDIR, not ELOOP, for a link opened with ``O_DIRECTORY |
O_NOFOLLOW``. Open flags are looked up on each call, and a missing one raises
``NotImplementedError``: without them nothing here can refuse a link, and no
fallback opens by path. Data is read through :class:`io.FileIO`, never
``open``, which the volume's open() shim patches.
"""

from __future__ import annotations

import contextlib
import errno
import functools
import io
import operator
import os
import secrets
import stat
from pathlib import Path

from ccs.core.exceptions import WORKSPACE_LINK_KIND, WORKSPACE_STATE_KIND, WorkspacePathRefused

from .regular_file import NotRegularFile
from .state_dir import NO_STATE_DIRECTORY_ERRNOS, STATE_DIR_NAME, is_state_name, refuse_state_file_link

_DIRECTORY_FLAGS = ("O_RDONLY", "O_DIRECTORY", "O_NOFOLLOW", "O_CLOEXEC")
_READ_FLAGS = ("O_RDONLY", "O_NOFOLLOW", "O_NONBLOCK", "O_CLOEXEC")
_STAGE_FLAGS = ("O_WRONLY", "O_CREAT", "O_EXCL", "O_NOFOLLOW", "O_CLOEXEC")
_NEW_FILE_MODE = 0o644
# Until the replaced file's own group and mode are set, open to nobody else.
_PRIVATE_MODE = 0o600
_PERMISSION_BITS = 0o777
# Linux shows one number for every user, and one for every group, that a
# container has no number for. These settings hold it; this is the default.
_KERNEL_SETTINGS = Path("/proc/sys/kernel")
_DEFAULT_UNNAMED_ID = 65534
# 64 random bits: a fresh staging name for every write.
_STAGE_TOKEN_BYTES = 8


def _flags(names: tuple[str, ...]) -> int:
    missing = [name for name in names if not hasattr(os, name)]
    if missing:
        raise NotImplementedError(
            f"this platform has no os.{', os.'.join(missing)}, so a workspace file "
            "cannot be opened without following links"
        )
    return functools.reduce(operator.or_, (getattr(os, name) for name in names))


def _names(rel: str) -> list[str]:
    names = rel.split("/")
    if any(name in ("", ".", "..") for name in names):
        raise ValueError("a workspace file is named by a resolved path relative to the root")
    return names


def _refuse_if_link(parent_fd: int, name: str) -> None:
    """Raise the link refusal when ``name`` in ``parent_fd`` is a link now.
    Called after an open failed, so a link swapped out again in between
    leaves the open's own error to be raised."""
    try:
        info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except OSError:
        return
    if stat.S_ISLNK(info.st_mode):
        raise WorkspacePathRefused(WORKSPACE_LINK_KIND) from None


def _open_in(parent_fd: int, name: str, flags: int) -> int:
    try:
        return os.open(name, flags, dir_fd=parent_fd)
    except OSError:
        _refuse_if_link(parent_fd, name)
        raise


def _enter(parent_fd: int, name: str, create: bool) -> int:
    """Open directory ``name`` in ``parent_fd``; with ``create``, make it
    first when nothing is there. ``mkdir`` never follows a link at its last
    component, so a link put there makes nothing at its target."""
    flags = _flags(_DIRECTORY_FLAGS)
    try:
        return _open_in(parent_fd, name, flags)
    except FileNotFoundError:
        if not create:
            raise
    with contextlib.suppress(FileExistsError):
        os.mkdir(name, dir_fd=parent_fd)
    return _open_in(parent_fd, name, flags)


def _identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _state_identity(root_fd: int) -> tuple[int, int] | None:
    """The state directory's device and inode, its own link followed, or
    ``None`` when no directory is there."""
    try:
        info = os.stat(STATE_DIR_NAME, dir_fd=root_fd)
    except OSError as exc:
        if exc.errno in NO_STATE_DIRECTORY_ERRNOS:
            return None
        raise
    return _identity(info) if stat.S_ISDIR(info.st_mode) else None


def _open_parent(root: Path, rel: str, create: bool) -> tuple[int, str]:
    """Open the directory that holds ``rel``'s file, from ``root`` one
    directory at a time, and return its descriptor, which the caller
    closes, with the file's own name."""
    if rel == ".":
        raise IsADirectoryError(errno.EISDIR, "the workspace root is a directory, not a file")
    names = _names(rel)
    if is_state_name(rel):
        raise WorkspacePathRefused(WORKSPACE_STATE_KIND)
    fd = os.open(root, _flags(_DIRECTORY_FLAGS))
    try:
        state = _state_identity(fd)
        for name in names[:-1]:
            child = _enter(fd, name, create)
            os.close(fd)
            fd = child
            if state is not None and _identity(os.fstat(fd)) == state:
                raise WorkspacePathRefused(WORKSPACE_STATE_KIND)
    except BaseException:
        os.close(fd)
        raise
    return fd, names[-1]


def _require_regular(fd: int, rel: str) -> os.stat_result:
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode):
        code = errno.EISDIR if stat.S_ISDIR(info.st_mode) else errno.EINVAL
        raise NotRegularFile(code, f"{rel} is not a regular file")
    return info


def _stat_leaf(parent_fd: int, leaf: str) -> os.stat_result | None:
    """The leaf's own status just before it is opened, or ``None`` when it
    cannot be taken."""
    try:
        return os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
    except OSError:
        return None


def _has_one_name(before: os.stat_result | None, opened: os.stat_result) -> bool:
    """Whether the opened file is shown to have had a single name, the one the
    walk opened. The opened file's own count is not enough: a name removed
    between the open and the ``fstat`` leaves a state file with one name, the
    state directory's. The look just before the open shows which file the
    one name was."""
    return (
        before is not None
        and _identity(before) == _identity(opened)
        and before.st_nlink == 1
        and opened.st_nlink == 1
    )


def read_workspace_file(root: Path, rel: str) -> bytes:
    """The bytes of the file ``rel`` names under ``root``, read through real
    directories only, unless the opened file is another name for a state
    file. Raises :class:`~ccs.core.exceptions.WorkspacePathRefused`
    as the module says, :class:`NotRegularFile` for anything but a regular
    file (a FIFO is refused without blocking), and the open's own ``OSError``
    otherwise (``FileNotFoundError`` for a missing file or directory)."""
    parent_fd, leaf = _open_parent(root, rel, create=False)
    try:
        before = _stat_leaf(parent_fd, leaf)
        fd = _open_in(parent_fd, leaf, _flags(_READ_FLAGS))
    finally:
        os.close(parent_fd)
    try:
        opened = _require_regular(fd, rel)
        if not _has_one_name(before, opened):
            refuse_state_file_link(root, opened)
    except BaseException:
        os.close(fd)  # FileIO would refuse a directory's descriptor and leave it open
        raise
    with io.FileIO(fd, "rb", closefd=True) as handle:
        return handle.readall()


def _write_durably(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]
    os.fsync(fd)


def _file_to_replace(parent_fd: int, leaf: str) -> os.stat_result | None:
    """The status of the regular file at ``leaf``, or ``None`` when none is
    there. Any other failure to look is raised: a mode that could not be read
    is not a missing file, which would get the more open default."""
    try:
        info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    return info if stat.S_ISREG(info.st_mode) else None


def _is_unnamed(number: int, setting: str) -> bool:
    """Whether ``number`` stands for a user or group without one. It can also
    be a real one in the container, usually ``nobody``, so a file is never
    given to it."""
    try:
        return number == int((_KERNEL_SETTINGS / setting).read_text())
    except (OSError, ValueError):
        return number == _DEFAULT_UNNAMED_ID


def _take_group(fd: int, group: int) -> bool:
    """Put the file ``fd`` in ``group`` and say whether it is there now. A new
    file gets its directory's group or the process's, and only a member or a
    privileged process may give it another."""
    if os.fstat(fd).st_gid != group and not _is_unnamed(group, "overflowgid"):
        with contextlib.suppress(OSError):
            os.fchown(fd, -1, group)
    return os.fstat(fd).st_gid == group


def _take_owner(fd: int, owner: int) -> None:
    """Give the file ``fd`` to ``owner`` when the system allows it, which it
    does for a privileged process only. Without this, such a process would lock
    the owner of a private file out of it."""
    if os.fstat(fd).st_uid != owner and not _is_unnamed(owner, "overflowuid"):
        with contextlib.suppress(OSError):
            os.fchown(fd, owner, -1)


def _take_access(fd: int, old: os.stat_result) -> None:
    """Give the still private file ``fd`` the group, the permission bits and
    the owner of the file it replaces, in that order: the bits must never be
    another group's, and only the owner may set them. When the group cannot be
    kept, the old group's members count as everyone else, so the new group and
    everyone else get only what both had. The set-id bits are left out, as an
    ordinary user's write into the file in place clears them. A mode that is
    already right is left alone: a filesystem that gives every file one mode
    can refuse any change."""
    mode = old.st_mode & _PERMISSION_BITS
    if not _take_group(fd, old.st_gid):
        both = mode >> 3 & mode & stat.S_IRWXO
        mode = mode & stat.S_IRWXU | both << 3 | both
    if stat.S_IMODE(os.fstat(fd).st_mode) != mode:
        os.fchmod(fd, mode)
    _take_owner(fd, old.st_uid)


def _stage_in(parent_fd: int, leaf: str, data: bytes) -> str:
    old = _file_to_replace(parent_fd, leaf)
    name = f"{leaf}.{secrets.token_hex(_STAGE_TOKEN_BYTES)}.tmp"
    created = _NEW_FILE_MODE if old is None else _PRIVATE_MODE
    fd = os.open(name, _flags(_STAGE_FLAGS), created, dir_fd=parent_fd)
    try:
        try:
            if old is not None:
                _take_access(fd, old)
            _write_durably(fd, data)
        finally:
            os.close(fd)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(name, dir_fd=parent_fd)
        raise
    return name


def stage_workspace_file(root: Path, rel: str, data: bytes) -> str:
    """Write ``data`` durably to a new file beside the one ``rel`` names and
    return the new file's name, for :func:`replace_workspace_file`. Missing
    directories on the way are made. The new file is created exclusively,
    under a fresh random name, and never through a link; on any failure it
    is removed and nothing else has changed. It gets the permission bits of
    the file it will replace before any content goes in, with that file's
    group and owner where the system allows it, and fewer bits when the group
    cannot be kept; with no file there, ``0644`` less the umask."""
    parent_fd, leaf = _open_parent(root, rel, create=True)
    try:
        return _stage_in(parent_fd, leaf, data)
    finally:
        os.close(parent_fd)


def _one_name(name: str) -> str:
    if len(_names(name)) != 1 or is_state_name(name):
        raise ValueError("a staged file is named by its own name only")
    return name


def replace_workspace_file(root: Path, rel: str, staged: str) -> None:
    """Move the staged file ``staged`` onto the file ``rel`` names, walking the
    path again rather than trusting the staging walk. When the move fails the
    staged file is removed; when the walk is refused it is left where it was
    staged, which the refused walk no longer reaches."""
    _one_name(staged)
    parent_fd, leaf = _open_parent(root, rel, create=False)
    try:
        os.replace(staged, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
    except OSError:
        with contextlib.suppress(OSError):
            os.unlink(staged, dir_fd=parent_fd)
        raise
    finally:
        os.close(parent_fd)


def remove_workspace_file(root: Path, rel: str) -> None:
    """Remove the file ``rel`` names, reached through real directories only;
    a link at its own name is removed, never followed."""
    parent_fd, leaf = _open_parent(root, rel, create=False)
    try:
        os.unlink(leaf, dir_fd=parent_fd)
    finally:
        os.close(parent_fd)
