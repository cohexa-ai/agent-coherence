# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What a run on two hosts needs before its first round, and the report it
leaves. Not a test module.

``tools/run_two_host.py`` starts a run and judges it. From a machine that can
reach both hosts by SSH::

    CCS_TWO_HOST_FIRST=<name> CCS_TWO_HOST_PEER=<name> python3 tools/run_two_host.py [NAME]

Without ``CCS_TWO_HOST_FIRST`` the first host is the machine this runs on.
``CCS_TWO_HOST_SSH_CONFIG`` names an SSH config for the names, and
``CCS_TWO_HOST_PYTHON`` the interpreter on the hosts.

Both hosts need Debian or Ubuntu, clocks in step, and Python 3.11 or newer
with ``pyyaml`` and ``psycopg`` (not installed with ``--user``). Every TCP port
has to be open between them: the store takes 5499, and each coordinator any
free one. The first host also needs ``openssl`` and the Postgres server package.

A run works in a directory of its own under ``~/two-host-runs`` on each host
and deletes it at the end, also after Ctrl-C. A run that is killed leaves it
there, keys included, with its Postgres server still running.
"""

from __future__ import annotations

import datetime
import os
import secrets
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import pytest

from ccs.coordinator.postgres.provisioning import SCHEMA_VERSION
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.testing.process_harness import ProcessRaceHarness
from tests.two_host import _report
from tests.two_host._hosts import (
    Agent,
    Hidden,
    Host,
    Refused,
    address_of,
    archive,
    check_code,
    check_two_machines,
    clean_commit,
    identity_of,
    look,
    remove,
    ship,
)
from tests.two_host._setup import mint, own_server

PEER = os.environ.get("CCS_TWO_HOST_PEER", "")
# More than any leg takes, so that a machine's own shutdown never ends one.
LEG_SEC = 300


def needs_two_machines(scenario: str, clause: str, reason: str = "") -> pytest.MarkDecorator:
    """The mark of a file that one machine skips, with a line that says what is
    not shown, and which scenario of the command shows it."""
    harness = ProcessRaceHarness()
    told = f"not shown by this run{reason}. With two machines: tools/run_two_host.py {scenario}"
    harness.declare_exemption(subject=PostgresArtifactRegistry.__name__, clause=clause, reason=told)
    return pytest.mark.skipif(not PEER, reason=harness.report()[0])


@dataclass
class Run:
    """The two hosts of one run and what its tests write down for the report."""

    hosts: tuple[Host, Host]
    facts: tuple[dict[str, Any], dict[str, Any]]
    commit: str
    folder: Path
    report: dict[str, Any] = field(default_factory=dict)
    private: list[Hidden] = field(default_factory=list)

    def write_down_the_hosts(self) -> None:
        """Which two machines these were, with their ids blurred."""
        check_two_machines(*self.facts)
        salt = secrets.token_hex(16)
        self.report["hosts"] = {
            host.label: {name: _report.blurred(name, seen[name].reveal(), salt) for name in ("machine", "boot")}
            for host, seen in zip(self.hosts, self.facts, strict=True)
        }

    def write_the_report(self, kind: str) -> None:
        """The command judges it. A run that ended early leaves one with parts missing."""
        today = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
        self.report |= {"scope": _report.KINDS[kind].scope, "run": os.environ["CCS_TWO_HOST_RUN"], "date": today}
        self.report |= {"commit": self.commit, "schema": SCHEMA_VERSION}
        (self.folder / "report.json").write_text(_report.written(self.report, self.private))


def _host(label: str, name: str, folder: Path) -> Host:
    config = os.environ.get("CCS_TWO_HOST_SSH_CONFIG")
    ssh = ("ssh", *(("-F", config) if config else ()), name)
    python = os.environ.get("CCS_TWO_HOST_PYTHON", "python3")
    return Host(label, folder / "agents.log", Hidden(ssh if name else ()), python=python)


def _checked(hosts: list[Host], digest: str) -> tuple[tuple[Host, Host], tuple[dict[str, Any], dict[str, Any]]]:
    """Two hosts with what is known of them, once they are two and run the shipped code."""
    facts = [look(host) for host in hosts]
    for host, seen in zip(hosts, facts, strict=True):
        check_code(seen, host.tree, digest)
    check_two_machines(*facts)
    known = [replace(host, address=address_of(seen), identity=identity_of(seen)) for host, seen in zip(hosts, facts)]
    return (known[0], known[1]), (facts[0], facts[1])


@contextmanager
def both_hosts() -> Iterator[Run]:
    """Both hosts with the commit's own code on them, or a refusal."""
    if "CCS_TWO_HOST_DIR" not in os.environ:
        raise Refused("start this with tools/run_two_host.py")
    folder, commit = Path(os.environ["CCS_TWO_HOST_DIR"]), clean_commit()
    data, digest = archive(commit)
    names = (os.environ.get("CCS_TWO_HOST_FIRST", ""), PEER)
    shipped: list[Host] = []
    try:
        for label, name in zip(_report.HOSTS, names, strict=True):
            shipped.append(ship(_host(label, name, folder), data))
        hosts, facts = _checked(shipped, digest)
        private = [seen[name] for seen in facts for name in ("machine", "boot", "address")]
        yield Run(hosts, facts, commit, folder, private=private)
    finally:
        remove(shipped)


@contextmanager
def store_of(
    run: Run, certificates: Callable[[tuple[Host, Host]], None] = mint
) -> Iterator[tuple[Agent, Hidden]]:
    """This run's own Postgres server on the first host: its owner, and the way in for coordinators."""
    certificates(run.hosts)
    with own_server(run.hosts) as (dsn, url):
        owner = Agent(run.hosts[0], "hold", owner=dsn)
        try:
            run.report["postgres"] = owner.hello["server"]
            yield owner, url
        finally:
            owner.close()
