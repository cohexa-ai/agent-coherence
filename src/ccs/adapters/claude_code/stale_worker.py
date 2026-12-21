# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A coordinator that holds the workspace lock while nothing listens on its port.

The ``--prepare-for-migration`` of agent-coherence 0.16.1 and earlier closes the
coordinator's port but leaves its detached worker running. The worker keeps the
``flock`` on ``.coherence/server.pid``, and the file keeps naming its pid and
port. No start can follow it, and no request reaches it.

:func:`find_stale_worker` names such a worker and says whether it is confirmed
to be this workspace's coordinator. It is confirmed when all of these hold:

- the workspace lock is held, and ``server.pid`` names a pid and a port with no
  ``backend=`` line;
- the pid is not 1, this process or this process's parent;
- the command line the kernel holds for the pid is the detached worker's,
  ``-m ccs.cli.coherence_coordinator --_daemonized --root <root>``, and that
  root is this workspace's directory: the same directory on disk, compared by
  device and inode, not by spelling;
- the pid has this workspace's ``server.pid`` open, as the lock holder does.

Such a worker is stale only when a connection to its port is refused: nothing
listens there. A port that times out or answers is not evidence.

Only a confirmed worker may be signalled. The command line and open files are
read from the kernel: ``/proc`` on Linux, ``sysctl`` and ``libproc`` on macOS.
Anything this cannot read (another user's process, a ``/proc`` mounted with
``hidepid``, another platform) leaves the worker unconfirmed, and its refusal
says why.
"""

from __future__ import annotations

import ctypes
import ctypes.util
import errno
import os
import socket
import stat
import struct
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from ccs.adapters.claude_code.coordinator_pin import (
    PID_FILE_NAME,
    coordinator_lock_held,
    lines_of,
    read_pid_file,
)

#: The worker's arguments after the interpreter, up to its root, in every
#: release since the detached worker began.
_WORKER_ARGS = ("-m", "ccs.cli.coherence_coordinator", "--_daemonized", "--root")
_DEFAULT_BIND_HOST = "127.0.0.1"
_CONNECT_TIMEOUT_SEC = 1.0


@dataclass(frozen=True)
class StaleWorker:
    """A process that holds the workspace lock while ``server.pid`` names it
    with a port. ``refusal`` is None once it is confirmed as this workspace's
    coordinator with nothing listening on that port; otherwise it says why the
    process is not confirmed, and it must not be signalled."""

    pid: int
    port: int
    refusal: str | None = None


class _Unconfirmed(Exception):
    """Why a pid is not confirmed as this workspace's coordinator."""


def find_stale_worker(root: Path) -> StaleWorker | None:
    """The process ``server.pid`` names with a port while ``root``'s workspace
    lock is held; None when there is none, or when it is confirmed as this
    workspace's coordinator and a connection to its port is not refused. The
    port is dialled only for a confirmed coordinator."""
    coherence_dir = root / ".coherence"
    lines = lines_of(read_pid_file(coherence_dir))
    if lines.pid is None or lines.port is None or lines.backend is not None:
        return None
    pid_file = coherence_dir / PID_FILE_NAME
    if coordinator_lock_held(pid_file) is not True:
        return None
    try:
        bind_host = _confirmed_bind_host(root, pid_file, lines.pid)
    except _Unconfirmed as refusal:
        return StaleWorker(lines.pid, lines.port, str(refusal))
    if not _nothing_listens(bind_host, lines.port):
        return None
    return StaleWorker(lines.pid, lines.port)


def _confirmed_bind_host(root: Path, pid_file: Path, pid: int) -> str:
    """The bind host of the coordinator ``pid`` runs for ``root``; raises
    :class:`_Unconfirmed` when ``pid`` is not confirmed as that coordinator."""
    _refuse_reserved(pid)
    bind_host = _worker_bind_host(_command_line(pid), root)
    _require_open(pid, pid_file)
    return bind_host


def _refuse_reserved(pid: int) -> None:
    if pid <= 1:
        raise _Unconfirmed(f"pid {pid} belongs to the system")
    if pid == os.getpid():
        raise _Unconfirmed("it is this process")
    if pid == os.getppid():
        raise _Unconfirmed("it is the process that started this command")


def _worker_bind_host(argv: list[str], root: Path) -> str:
    """The bind host on a detached worker's command line for ``root``."""
    args = argv[1:]
    has_shape = tuple(args[:4]) == _WORKER_ARGS and (
        len(args) == 5 or (len(args) == 7 and args[5] == "--bind-host")
    )
    if not has_shape:
        raise _Unconfirmed("its command line is not a detached coordinator's")
    worker_root = args[4]
    if not os.path.isabs(worker_root) or not _same_file(worker_root, root):
        raise _Unconfirmed(f"its --root {worker_root} is not this workspace")
    return args[6] if len(args) == 7 else _DEFAULT_BIND_HOST


def _same_file(path: str | Path, other: str | Path) -> bool:
    try:
        return _file_identity(os.stat(path)) == _file_identity(os.stat(other))
    except OSError:
        return False


def _file_identity(status: os.stat_result) -> tuple[int, int]:
    # macOS libproc reports a 32-bit device number.
    return status.st_dev & 0xFFFFFFFF, status.st_ino


def _require_open(pid: int, pid_file: Path) -> None:
    """Raise :class:`_Unconfirmed` unless ``pid`` has ``pid_file`` open, as
    the process holding its lock does."""
    try:
        status = os.lstat(pid_file)
    except OSError as exc:
        raise _Unconfirmed(f"{pid_file} cannot be checked ({_why(exc)})") from None
    if not stat.S_ISREG(status.st_mode):
        raise _Unconfirmed(f"{pid_file} is not a regular file")
    target = _file_identity(status)
    try:
        holds_it = any(identity == target for identity in _OPEN_FILES(pid))
    except OSError as exc:
        raise _Unconfirmed(f"its open files cannot be listed ({_why(exc)})") from None
    if not holds_it:
        raise _Unconfirmed(f"it does not have {pid_file} open, as the process holding its lock does")


def _command_line(pid: int) -> list[str]:
    try:
        return _COMMAND_LINE(pid)
    except (OSError, struct.error) as exc:
        raise _Unconfirmed(f"its command line cannot be read ({_why(exc)})") from None


def _why(exc: Exception) -> str:
    return exc.strerror if isinstance(exc, OSError) and exc.strerror else str(exc)


def _nothing_listens(host: str, port: int) -> bool:
    """True only when a connection to ``host:port`` is refused. A timeout or
    any other failure is no evidence that the port is closed."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(_CONNECT_TIMEOUT_SEC)
        try:
            sock.connect((host, port))
        except ConnectionRefusedError:
            return True
        except OSError:
            return False
    return False


# --- Linux: /proc --------------------------------------------------------------


def _linux_command_line(pid: int) -> list[str]:
    raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    return [os.fsdecode(arg) for arg in raw.removesuffix(b"\0").split(b"\0")]


def _linux_open_files(pid: int) -> Iterator[tuple[int, int]]:
    for entry in Path(f"/proc/{pid}/fd").iterdir():
        try:
            yield _file_identity(entry.stat())
        except OSError:
            continue  # closed since the listing


# --- macOS: sysctl and libproc -------------------------------------------------

_CTL_KERN = 1
_KERN_ARGMAX = 8
_KERN_PROCARGS2 = 49
_PROC_PIDLISTFDS = 1
_PROX_FDTYPE_VNODE = 1
_PROC_PIDFDVNODEPATHINFO = 2
#: ``struct proc_fdinfo``: int32 fd, uint32 type.
_FDINFO_SIZE = 8
#: ``struct vnode_fdinfowithpath``; its ``vinfo_stat`` starts after the 24-byte
#: ``proc_fileinfo``: uint32 ``vst_dev`` at 24, uint64 ``vst_ino`` at 32.
_VNODE_PATH_INFO_SIZE = 1200
_VST_DEV_OFFSET = 24
_VST_INO_OFFSET = 32


def _darwin_command_line(pid: int) -> list[str]:
    """``KERN_PROCARGS2``: argc, the executable path, NUL padding, then argc
    NUL-terminated arguments (the environment follows)."""
    (arg_max,) = struct.unpack("i", _sysctl([_CTL_KERN, _KERN_ARGMAX], 4))
    raw = _sysctl([_CTL_KERN, _KERN_PROCARGS2, pid], arg_max)
    (argc,) = struct.unpack_from("i", raw)
    _executable, _, rest = raw[4:].partition(b"\0")
    return [os.fsdecode(arg) for arg in rest.lstrip(b"\0").split(b"\0")[:argc]]


def _sysctl(names: list[int], size: int) -> bytes:
    mib = (ctypes.c_int * len(names))(*names)
    buffer = ctypes.create_string_buffer(size)
    length = ctypes.c_size_t(size)
    if _LIBC.sysctl(mib, len(names), buffer, ctypes.byref(length), None, 0) != 0:
        raise _errno_error()
    return buffer.raw[: length.value]


def _darwin_open_files(pid: int) -> Iterator[tuple[int, int]]:
    needed = _LIBPROC.proc_pidinfo(pid, _PROC_PIDLISTFDS, 0, None, 0)
    if needed <= 0:
        raise _errno_error()
    # Room for descriptors opened since the size was read.
    listing = ctypes.create_string_buffer(needed + 32 * _FDINFO_SIZE)
    written = _LIBPROC.proc_pidinfo(pid, _PROC_PIDLISTFDS, 0, listing, len(listing))
    if written <= 0:
        raise _errno_error()
    for offset in range(0, written - _FDINFO_SIZE + 1, _FDINFO_SIZE):
        fd, kind = struct.unpack_from("iI", listing.raw, offset)
        if kind == _PROX_FDTYPE_VNODE and (identity := _darwin_vnode(pid, fd)) is not None:
            yield identity


def _darwin_vnode(pid: int, fd: int) -> tuple[int, int] | None:
    info = ctypes.create_string_buffer(_VNODE_PATH_INFO_SIZE)
    got = _LIBPROC.proc_pidfdinfo(pid, fd, _PROC_PIDFDVNODEPATHINFO, info, _VNODE_PATH_INFO_SIZE)
    if got != _VNODE_PATH_INFO_SIZE:
        return None  # closed since the listing
    (dev,) = struct.unpack_from("I", info.raw, _VST_DEV_OFFSET)
    (ino,) = struct.unpack_from("Q", info.raw, _VST_INO_OFFSET)
    return dev, ino


def _errno_error() -> OSError:
    number = ctypes.get_errno() or errno.EINVAL
    return OSError(number, os.strerror(number))


def _load_darwin() -> tuple[ctypes.CDLL, ctypes.CDLL]:
    libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
    libc.sysctl.argtypes = [
        ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t,
    ]
    libc.sysctl.restype = ctypes.c_int
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    libproc.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    libproc.proc_pidinfo.restype = ctypes.c_int
    libproc.proc_pidfdinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_int]
    libproc.proc_pidfdinfo.restype = ctypes.c_int
    return libc, libproc


# --- elsewhere: nothing to read ------------------------------------------------


def _unreadable(pid: int) -> list[str]:
    raise OSError(errno.ENOSYS, f"no reader for another process on {sys.platform}")


def _no_open_files(pid: int) -> Iterator[tuple[int, int]]:
    raise OSError(errno.ENOSYS, f"no reader for another process on {sys.platform}")


_COMMAND_LINE: Callable[[int], list[str]]
_OPEN_FILES: Callable[[int], Iterator[tuple[int, int]]]
if sys.platform.startswith("linux"):
    _COMMAND_LINE, _OPEN_FILES = _linux_command_line, _linux_open_files
elif sys.platform == "darwin":
    _LIBC, _LIBPROC = _load_darwin()
    _COMMAND_LINE, _OPEN_FILES = _darwin_command_line, _darwin_open_files
else:
    _COMMAND_LINE, _OPEN_FILES = _unreadable, _no_open_files
