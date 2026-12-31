# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator --print-unit USER``: the systemd unit that runs
``--serve`` for one workspace.

The unit is made for this workspace, this interpreter and that user, since all
three decide what it may protect. It is printed and never installed: writing
under ``/etc`` is the operator's step, with the operator's rights.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import ccs

#: With ``PrivateTmp=yes`` the unit sees its own, empty ones.
_PRIVATE_DIRS = ("/tmp", "/var/tmp")
#: What ``ProtectHome=yes`` hides.
_HOME_DIRS = ("/home", "/root", "/run/user")

#: systemd takes the program's own path as it is written, with no way to escape these.
_NOT_IN_A_PROGRAM = "$'\"\\"

_TEMPLATE = """\
# The agent-coherence coordinator of one workspace, from
# agent-coherence-coordinator --root WORKSPACE --print-unit USER.
# Print it again after moving the workspace or its Python environment.
[Unit]
Description=agent-coherence coordinator for {plain_root}
Documentation=https://github.com/cohexa-ai/agent-coherence/blob/main/docs/guide.md
After=local-fs.target
RequiresMountsFor={quoted_root}
# Keep trying while another coordinator holds the workspace.
StartLimitIntervalSec=0

[Service]
# Ready once the coordinator answers, so a unit ordered after this one finds it.
Type=notify
ExecStart={exec_start}
User={user}
UMask=0077

# 0: it was asked to stop, and stays stopped. 2: the start was refused, and a
# new one does not help until something is changed.
Restart=on-failure
RestartSec=5
RestartPreventExitStatus=2
TimeoutStartSec=60
TimeoutStopSec=30

# Files: all read-only but the state directory, which has to exist already.
ProtectSystem=strict
ReadWritePaths={state_dir}
ProtectHome={protect_home}
PrivateTmp=yes
PrivateDevices=yes

NoNewPrivileges=yes
CapabilityBoundingSet=
RestrictSUIDSGID=yes
RestrictNamespaces=yes
RestrictRealtime=yes
LockPersonality=yes
MemoryDenyWriteExecute=yes
# Without RemoveIPC=yes: it deletes the shared memory and semaphores of every
# process of the user, and the agents run as this user too.

ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
# systemd before 247 does not know all of these, and goes on without them.
ProtectHostname=yes
ProtectKernelLogs=yes
ProtectClock=yes
ProtectProc=invisible
ProcSubset=pid

# Loopback, and the Unix sockets of the journal and the readiness message. A
# store on another host needs a drop-in that allows its address.
RestrictAddressFamilies=AF_INET AF_UNIX
IPAddressDeny=any
IPAddressAllow=localhost

SystemCallArchitectures=native
SystemCallFilter=@system-service
SystemCallFilter=~@privileged @resources
SystemCallErrorNumber=EPERM

[Install]
WantedBy=multi-user.target

[X-AgentCoherence]
Workspace={plain_root}
"""


class UnitRefused(ValueError):
    """No unit can run this workspace's coordinator as that user; the message
    says why."""


def render_unit(root: Path, user: str) -> str:
    """The unit that serves ``root`` as ``user``. Raises :class:`UnitRefused`."""
    _refuse_user(user)
    # os.path: Path.is_dir raises where this user may not look.
    if not os.path.isdir(root):
        raise UnitRefused(f"{root} is not a directory, or this user may not enter it")
    interpreter = Path(sys.executable)
    if any(character in str(interpreter) for character in _NOT_IN_A_PROGRAM):
        raise UnitRefused(f"systemd cannot run a program at {str(interpreter)!r}; use another path")
    needed = (root, interpreter, *_where_python_runs_from(interpreter))
    for path in needed:
        _refuse_path(path)
    # -P: with -m alone Python would import from the working directory first.
    command = [str(interpreter), "-P", "-m", "ccs.cli.coherence_coordinator", "--serve", "--root", str(root)]
    return _TEMPLATE.format(
        plain_root=_specifiers(str(root)),
        quoted_root=_quoted(str(root)),
        exec_start=" ".join(_argument(word) for word in command),
        user=_specifiers(user),
        state_dir=_quoted(str(root / ".coherence")),
        # read-only: hiding the home directories would hide a path it needs.
        protect_home="read-only" if any(_is_under(path, _HOME_DIRS) for path in needed) else "yes",
    )


def _where_python_runs_from(interpreter: Path) -> tuple[Path, ...]:
    """The other directories the coordinator's process reads: what a virtual
    environment's interpreter links to, both prefixes, and this package, which
    an editable install leaves in its checkout."""
    return (
        interpreter.resolve(),
        Path(sys.prefix).resolve(),
        Path(sys.base_prefix).resolve(),
        Path(ccs.__file__).resolve().parent,
    )


def _refuse_user(user: str) -> None:
    try:
        import pwd  # noqa: PLC0415 — not on Windows, where the rest of the command still loads
    except ImportError as exc:
        raise UnitRefused("a systemd unit needs a Linux host") from exc
    try:
        uid = pwd.getpwnam(user).pw_uid
    except KeyError as exc:
        raise UnitRefused(f"no user {user!r} on this host; create it first") from exc
    if uid == 0:
        raise UnitRefused(
            "the coordinator does not need root, and a start as root takes .coherence away from "
            "every other user; name the user that runs the workspace's agents"
        )


def _refuse_path(path: Path) -> None:
    text = str(path)
    # A line that ends in a backslash goes on in the next one.
    if not text.isprintable() or text != text.rstrip() or text.endswith("\\"):
        raise UnitRefused(f"a unit file cannot hold the path {text!r}; use another path")
    if _is_under(path, _PRIVATE_DIRS):
        raise UnitRefused(f"{text} is in a temporary directory, which the unit does not see; move it")


def _is_under(path: Path, directories: tuple[str, ...]) -> bool:
    """Whether ``path`` is in one of them, or in what one of them links to: on
    some hosts /home is a link, and systemd follows it."""
    named = [Path(directory) for directory in directories]
    return any(path.is_relative_to(place) for place in (*named, *(directory.resolve() for directory in named)))


def _specifiers(text: str) -> str:
    """``text`` where systemd expands ``%`` and nothing else."""
    return text.replace("%", "%%")


def _quoted(text: str) -> str:
    """One word of a setting that takes a list."""
    escaped = _specifiers(text).replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _argument(text: str) -> str:
    """One word of ``ExecStart``, where ``$`` is expanded as well."""
    return _quoted(text).replace("$", "$$")
