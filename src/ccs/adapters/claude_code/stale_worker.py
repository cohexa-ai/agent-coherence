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
- the pid is a process id, at most ``2**31 - 1``, and not 1, this process or
  this process's parent;
- the command line the kernel holds for the pid is the detached worker's,
  ``-m ccs.cli.coherence_coordinator --_daemonized --root <root>`` with the
  options a start adds and no other, and that root is this workspace's
  directory: the same directory on disk, compared by device and inode, not by
  spelling;
- the pid has this workspace's ``server.pid`` open, as the lock holder does.

Such a worker is stale only when it listens on no TCP socket and a connection
to the port ``server.pid`` names is refused. A port that times out or answers
is not evidence, and neither is the port line alone: it can be edited.

Only a confirmed worker may be signalled, and :func:`end_stale_worker` checks it
again with the process pinned before it sends the signal. The command line,
open files and sockets are read from the kernel: ``/proc`` on Linux, ``sysctl``
and ``libproc`` on macOS. Anything this cannot read (another user's process, a
``/proc`` mounted with ``hidepid``, another platform) leaves the worker
unconfirmed, and its refusal says why.
"""

from __future__ import annotations

import contextlib
import ctypes
import ctypes.util
import errno
import os
import signal
import socket
import stat
import struct
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from ccs.adapters.claude_code.coordinator_pin import (
    PID_FILE_NAME,
    PidFileLines,
    coordinator_lock_held,
    lines_of,
    read_pid_file,
)

#: The worker's arguments after the interpreter, up to its root, in every
#: release since the detached worker began.
_WORKER_ARGS = ("-m", "ccs.cli.coherence_coordinator", "--_daemonized", "--root")
#: What may follow the root: nothing in releases up to 0.10.0, then the bind
#: host, then the bind host with the certificate and key of a worker that
#: serves https.
_WORKER_OPTIONS = ((), ("--bind-host",), ("--bind-host", "--tls-cert", "--tls-key"))
_DEFAULT_BIND_HOST = "127.0.0.1"
_CONNECT_TIMEOUT_SEC = 1.0
#: pid_t is a signed 32-bit int on Linux and macOS. ctypes cuts a larger
#: number down, so the macOS readers would check one process while os.kill
#: is handed another number.
_MAX_PID = 2**31 - 1


@dataclass(frozen=True)
class StaleWorker:
    """A process that holds the workspace lock while ``server.pid`` names it
    with a port. ``refusal`` is None once it is confirmed as this workspace's
    coordinator with nothing listening on that port; otherwise it says why the
    process is not confirmed, and it must not be signalled."""

    pid: int
    port: int
    refusal: str | None = None

    @property
    def confirmed(self) -> bool:
        return self.refusal is None


class _Unconfirmed(Exception):
    """Why a pid is not confirmed as this workspace's coordinator."""


def find_stale_worker(root: Path) -> StaleWorker | None:
    """The process ``server.pid`` names with a port while ``root``'s workspace
    lock is held; None when there is none, or when it is confirmed as this
    workspace's coordinator and it listens on a TCP socket or a connection to
    its port is not refused. The port is dialled only for a confirmed
    coordinator."""
    coherence_dir = root / ".coherence"
    lines = lines_of(read_pid_file(coherence_dir))
    pid_file = coherence_dir / PID_FILE_NAME
    if lines.port is None or not _names_lock_holder(lines, pid_file):
        return None
    try:
        bind_host = _confirmed_bind_host(root, pid_file, lines.pid)
        listening = _listens(lines.pid)
    except _Unconfirmed as refusal:
        return StaleWorker(lines.pid, lines.port, str(refusal))
    if listening or not _nothing_listens(bind_host, lines.port):
        return None
    return StaleWorker(lines.pid, lines.port)


def _names_lock_holder(lines: PidFileLines, pid_file: Path) -> bool:
    """True when ``server.pid`` names a pid, no other backend, and the workspace
    lock is held."""
    return lines.pid is not None and lines.backend is None and coordinator_lock_held(pid_file) is True


def confirmed_worker_pid(root: Path) -> int | None:
    """The pid ``server.pid`` names while ``root``'s workspace lock is held,
    once it is confirmed as this workspace's detached coordinator, whether or
    not it still listens. None when there is none, or it cannot be confirmed."""
    coherence_dir = root / ".coherence"
    lines = lines_of(read_pid_file(coherence_dir))
    pid_file = coherence_dir / PID_FILE_NAME
    if not _names_lock_holder(lines, pid_file):
        return None
    try:
        _confirmed_bind_host(root, pid_file, lines.pid)
    except _Unconfirmed:
        return None
    return lines.pid


def end_stale_worker(root: Path, pid: int) -> str | None:
    """Send SIGTERM to ``pid`` once a check made after pinning the process
    still confirms it as ``root``'s coordinator with nothing listening. None
    once it is signalled or has ended; otherwise why it was left running.

    The pin keeps the signal off a process that takes the pid after the
    check. On Linux the signal goes through a pidfd opened before the check.
    On macOS the process start time read before the check must match one read
    just before the signal, which leaves only the moment between that read and
    ``kill``."""
    try:
        _refuse_reserved(pid)
    except _Unconfirmed as refusal:
        return str(refusal)
    with contextlib.ExitStack() as stack:
        try:
            pin = stack.enter_context(_pinned(pid))
        except ProcessLookupError:
            return None
        except OSError as exc:
            return f"it cannot be pinned ({_why(exc)})"
        found = find_stale_worker(root)
        if found is None or found.pid != pid:
            return "a second check no longer finds it holding the workspace lock with nothing listening"
        if found.refusal is not None:
            return found.refusal
        try:
            _signal_through(pin, signal.SIGTERM)
        except OSError as exc:
            return f"it cannot be signalled ({_why(exc)})"
    return None


def _confirmed_bind_host(root: Path, pid_file: Path, pid: int) -> str:
    _refuse_reserved(pid)
    bind_host = _worker_bind_host(_command_line(pid), root)
    _require_open(pid, pid_file)
    return bind_host


def _refuse_reserved(pid: int) -> None:
    if pid <= 1:
        raise _Unconfirmed(f"pid {pid} belongs to the system")
    if pid > _MAX_PID:
        raise _Unconfirmed(f"pid {pid} is not a process id")
    if pid == os.getpid():
        raise _Unconfirmed("it is this process")
    if pid == os.getppid():
        raise _Unconfirmed("it is the process that started this command")


def _worker_bind_host(argv: list[str], root: Path) -> str:
    args = argv[1:]
    options, values = tuple(args[5::2]), args[6::2]
    has_shape = tuple(args[:4]) == _WORKER_ARGS and len(args) == 5 + 2 * len(options) and options in _WORKER_OPTIONS
    if not has_shape:
        raise _Unconfirmed("its command line is not a detached coordinator's")
    worker_root = args[4]
    if not os.path.isabs(worker_root) or not _same_file(worker_root, root):
        raise _Unconfirmed(f"its --root {worker_root} is not this workspace")
    return values[0] if values else _DEFAULT_BIND_HOST


def _same_file(path: str | Path, other: str | Path) -> bool:
    try:
        return _file_identity(os.stat(path)) == _file_identity(os.stat(other))
    except OSError:
        return False


def _file_identity(status: os.stat_result) -> tuple[int, int]:
    # macOS libproc reports a 32-bit device number.
    return status.st_dev & 0xFFFFFFFF, status.st_ino


def _require_open(pid: int, pid_file: Path) -> None:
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


def _listens(pid: int) -> bool:
    try:
        return _LISTENING(pid)
    except OSError as exc:
        raise _Unconfirmed(f"its sockets cannot be listed ({_why(exc)})") from None


@dataclass(frozen=True)
class _ProcessPin:
    """A process held still for a signal: on Linux ``handle`` is a pidfd, on
    macOS the process start time as (seconds, microseconds)."""

    pid: int
    handle: object


@contextlib.contextmanager
def _pinned(pid: int) -> Iterator[_ProcessPin]:
    pin = _ProcessPin(pid, _PIN_OPEN(pid))
    try:
        yield pin
    finally:
        _PIN_CLOSE(pin)


def _signal_through(pin: _ProcessPin, signum: int) -> bool:
    """Send ``signum`` to the pinned process; False, with nothing sent, when it
    has ended or its pid now belongs to another process."""
    return _PIN_SIGNAL(pin, signum)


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


def _linux_command_line(pid: int) -> list[str]:
    raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    return [os.fsdecode(arg) for arg in raw.removesuffix(b"\0").split(b"\0")]


def _linux_open_files(pid: int) -> Iterator[tuple[int, int]]:
    for entry in Path(f"/proc/{pid}/fd").iterdir():
        try:
            yield _file_identity(entry.stat())
        except OSError:
            continue  # closed since the listing


#: ``TCP_LISTEN`` in the ``st`` column of ``/proc/<pid>/net/tcp``.
_LINUX_TCP_LISTEN = "0A"


def _linux_listening(pid: int) -> bool:
    """Whether one of the pid's own sockets is a TCP listener in its network
    namespace's ``tcp`` or ``tcp6`` table."""
    sockets = set()
    for entry in Path(f"/proc/{pid}/fd").iterdir():
        try:
            target = os.readlink(entry)
        except OSError:
            continue  # closed since the listing
        if target.startswith("socket:[") and target.endswith("]"):
            sockets.add(target[len("socket:["):-1])
    return bool(sockets) and any(_linux_listeners(pid, table) & sockets for table in ("tcp", "tcp6"))


def _linux_listeners(pid: int, table: str) -> set[str]:
    """The socket inodes of the TCP listeners in one table."""
    try:
        rows = Path(f"/proc/{pid}/net/{table}").read_text().splitlines()[1:]
    except FileNotFoundError:
        if table == "tcp6":
            return set()  # a kernel without IPv6 has no tcp6 table
        raise
    return {fields[9] for row in rows if len(fields := row.split()) > 9 and fields[3] == _LINUX_TCP_LISTEN}


def _linux_signal(pin: _ProcessPin, signum: int) -> bool:
    try:
        signal.pidfd_send_signal(pin.handle, signum)
    except ProcessLookupError:
        return False
    return True


def _linux_unpin(pin: _ProcessPin) -> None:
    os.close(pin.handle)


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
_PROX_FDTYPE_SOCKET = 2
_PROC_PIDFDSOCKETINFO = 3
#: ``struct socket_fdinfo``: the 24-byte ``proc_fileinfo``, then ``socket_info``,
#: with int ``soi_type`` at 176, int ``soi_family`` at 184 and short
#: ``soi_options`` at 188. The layout is the same on x86_64 and arm64.
_SOCKET_FDINFO_SIZE = 792
_SOI_TYPE_OFFSET = 176
_SOI_FAMILY_OFFSET = 184
_SOI_OPTIONS_OFFSET = 188
_SO_ACCEPTCONN = 0x0002
_PROC_PIDTBSDINFO = 3
#: ``struct proc_bsdinfo``: uint32 ``pbi_pid`` at 12, then uint64
#: ``pbi_start_tvsec`` and ``pbi_start_tvusec`` from 120.
_BSDINFO_SIZE = 136
_PBI_PID_OFFSET = 12
_PBI_START_OFFSET = 120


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
    return buffer[: length.value]


def _darwin_fds(pid: int) -> list[tuple[int, int]]:
    """Each open descriptor of the pid with its ``PROX_FDTYPE_*`` kind."""
    needed = _LIBPROC.proc_pidinfo(pid, _PROC_PIDLISTFDS, 0, None, 0)
    if needed <= 0:
        raise _errno_error()
    # Room for descriptors opened since the size was read.
    listing = ctypes.create_string_buffer(needed + 32 * _FDINFO_SIZE)
    written = _LIBPROC.proc_pidinfo(pid, _PROC_PIDLISTFDS, 0, listing, len(listing))
    if written <= 0:
        raise _errno_error()
    return [struct.unpack_from("iI", listing, offset) for offset in range(0, written - _FDINFO_SIZE + 1, _FDINFO_SIZE)]


def _darwin_open_files(pid: int) -> Iterator[tuple[int, int]]:
    for fd, kind in _darwin_fds(pid):
        if kind == _PROX_FDTYPE_VNODE and (identity := _darwin_vnode(pid, fd)) is not None:
            yield identity


def _darwin_listening(pid: int) -> bool:
    return any(kind == _PROX_FDTYPE_SOCKET and _darwin_listens_on(pid, fd) for fd, kind in _darwin_fds(pid))


def _darwin_listens_on(pid: int, fd: int) -> bool:
    info = ctypes.create_string_buffer(_SOCKET_FDINFO_SIZE)
    ctypes.set_errno(0)
    got = _LIBPROC.proc_pidfdinfo(pid, fd, _PROC_PIDFDSOCKETINFO, info, _SOCKET_FDINFO_SIZE)
    if got != _SOCKET_FDINFO_SIZE:
        if ctypes.get_errno() in (errno.EBADF, errno.ENOTSOCK):
            return False  # closed, or reused for another kind, since the listing
        raise _errno_error()
    (kind,) = struct.unpack_from("i", info, _SOI_TYPE_OFFSET)
    (family,) = struct.unpack_from("i", info, _SOI_FAMILY_OFFSET)
    (options,) = struct.unpack_from("H", info, _SOI_OPTIONS_OFFSET)
    # An AF_UNIX listener has SO_ACCEPTCONN too.
    return kind == socket.SOCK_STREAM and family in (socket.AF_INET, socket.AF_INET6) and bool(options & _SO_ACCEPTCONN)


def _darwin_start_time(pid: int) -> tuple[int, int]:
    info = ctypes.create_string_buffer(_BSDINFO_SIZE)
    ctypes.set_errno(0)
    if _LIBPROC.proc_pidinfo(pid, _PROC_PIDTBSDINFO, 0, info, _BSDINFO_SIZE) != _BSDINFO_SIZE:
        raise _errno_error()
    (reported,) = struct.unpack_from("I", info, _PBI_PID_OFFSET)
    if reported != pid:
        raise OSError(errno.ESRCH, os.strerror(errno.ESRCH))
    seconds, micros = struct.unpack_from("QQ", info, _PBI_START_OFFSET)
    return seconds, micros


def _darwin_signal(pin: _ProcessPin, signum: int) -> bool:
    try:
        if _darwin_start_time(pin.pid) != pin.handle:
            return False  # the pid now belongs to another process
        os.kill(pin.pid, signum)
    except ProcessLookupError:
        return False
    return True


def _darwin_vnode(pid: int, fd: int) -> tuple[int, int] | None:
    info = ctypes.create_string_buffer(_VNODE_PATH_INFO_SIZE)
    got = _LIBPROC.proc_pidfdinfo(pid, fd, _PROC_PIDFDVNODEPATHINFO, info, _VNODE_PATH_INFO_SIZE)
    if got != _VNODE_PATH_INFO_SIZE:
        return None  # closed since the listing
    (dev,) = struct.unpack_from("I", info, _VST_DEV_OFFSET)
    (ino,) = struct.unpack_from("Q", info, _VST_INO_OFFSET)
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


def _unreadable(pid: int) -> list[str]:
    raise OSError(errno.ENOSYS, f"no reader for another process on {sys.platform}")


def _no_open_files(pid: int) -> Iterator[tuple[int, int]]:
    raise OSError(errno.ENOSYS, f"no reader for another process on {sys.platform}")


def _no_socket_reader(pid: int) -> bool:
    raise OSError(errno.ENOSYS, f"no reader for another process on {sys.platform}")


def _unpinnable(pid: int) -> object:
    raise OSError(errno.ENOSYS, f"no process pin on {sys.platform}")


def _no_signal(pin: _ProcessPin, signum: int) -> bool:
    raise OSError(errno.ENOSYS, f"no process pin on {sys.platform}")


def _nothing_to_unpin(pin: _ProcessPin) -> None:
    return None


_COMMAND_LINE: Callable[[int], list[str]]
_OPEN_FILES: Callable[[int], Iterator[tuple[int, int]]]
_LISTENING: Callable[[int], bool]
_PIN_OPEN: Callable[[int], object]
_PIN_SIGNAL: Callable[[_ProcessPin, int], bool]
_PIN_CLOSE: Callable[[_ProcessPin], None]
if sys.platform.startswith("linux"):
    _COMMAND_LINE, _OPEN_FILES, _LISTENING = _linux_command_line, _linux_open_files, _linux_listening
    # pidfd_open needs Linux 5.3; without it, nothing is signalled.
    _PIN_OPEN = getattr(os, "pidfd_open", _unpinnable)
    _PIN_SIGNAL, _PIN_CLOSE = _linux_signal, _linux_unpin
elif sys.platform == "darwin":
    _LIBC, _LIBPROC = _load_darwin()
    _COMMAND_LINE, _OPEN_FILES, _LISTENING = _darwin_command_line, _darwin_open_files, _darwin_listening
    _PIN_OPEN, _PIN_SIGNAL, _PIN_CLOSE = _darwin_start_time, _darwin_signal, _nothing_to_unpin
else:
    _COMMAND_LINE, _OPEN_FILES, _LISTENING = _unreadable, _no_open_files, _no_socket_reader
    _PIN_OPEN, _PIN_SIGNAL, _PIN_CLOSE = _unpinnable, _no_signal, _nothing_to_unpin
