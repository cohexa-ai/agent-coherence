# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The store and the coordinators of a commit race. Not a test module.

:class:`Pair` runs one coordinator on each of two hosts on ONE tenant. That is
NOT a supported setup: a tenant has one coordinator. The race does it only to
reach the store's own arbitration, through a pin that ``_agent.py`` writes for
the second coordinator and that no command writes.
"""

from __future__ import annotations

import re
import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from ccs.coordinator.postgres.provisioning import render_provisioning_sql
from tests.two_host._hosts import Agent, Hidden, Host, HostFailed

PORT = 5499
ROLE = "ccs_app"
_FUNCTION = re.compile(r"CREATE (?:OR REPLACE )?FUNCTION \w+\.(\w+)\(.*?\$ccs\$(.*?)\$ccs\$;", re.DOTALL)


@dataclass(frozen=True)
class Store:
    """One provisioned schema, and how a coordinator logs in to it. ``url``
    carries no password, has a ``%s`` for the CA's path when it needs one, and
    ends where another key can follow."""

    schema: str
    url: Hidden
    password: Hidden | None = None

    def environment(self, host: Host) -> dict[str, str]:
        """What selects this store for the coordinator on ``host``, its connection named for the host."""
        url = self.url.reveal().replace("%s", f"{host.folder}/certs/ca.pem") + f"application_name={host.label}"
        return {"CCS_REMOTE_COORDINATOR": "1", "CCS_REGISTRY_URL": url, "CCS_REGISTRY_SCHEMA": self.schema}


def mint(hosts: tuple[Host, Host]) -> None:
    """One CA and one certificate for both addresses, in ``certs`` on both hosts."""
    first, second = hosts
    names = " ".join(host.address.reveal() for host in hosts)
    first.run(f"bash {first.tree}/examples/cross_host/mint_certs.sh {first.folder}/certs {names}")
    second.run(f"umask 077 && tar -C {second.folder} -xf -", first.run(f"tar -C {first.folder} -cf - certs"))


# The server runs as the login user, on the private address only. The owner
# comes in through a socket in a directory of its own, and has no password.
_START = """set -eu
umask 077
cd {folder}
bin=$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1)
mkdir socket
"$bin/initdb" -D db --auth-local=peer --auth-host=reject >/dev/null
printf 'local all all peer\\n' > db/pg_hba.conf
for address in {addresses}; do
  printf 'hostssl all all %s/32 scram-sha-256\\n' "$address" >> db/pg_hba.conf
done
cat >> db/postgresql.conf <<END
port = {port}
listen_addresses = '{address}'
unix_socket_directories = '$PWD/socket'
ssl = on
ssl_cert_file = '$PWD/certs/server.pem'
ssl_key_file = '$PWD/certs/server.key'
END
"$bin/pg_ctl" -D db -w -l server.log start >/dev/null || {{ cat server.log >&2; exit 1; }}
"""
_STOP = """cd {folder} && cat server.log >&2
$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1)/pg_ctl -D db -m fast -w stop >/dev/null"""


@contextmanager
def own_server(hosts: tuple[Host, Host]) -> Iterator[tuple[str, Hidden]]:
    """A Postgres server of this run's own on the first host: its owner's DSN
    there, and the URL that both coordinators log in with."""
    first = hosts[0]
    addresses = [host.address.reveal() for host in hosts]
    first.run(_START.format(folder=first.folder, addresses=" ".join(addresses), address=addresses[0], port=PORT))
    try:
        url = f"postgresql://{ROLE}@{addresses[0]}:{PORT}/postgres?sslmode=verify-full&sslrootcert=%s&"
        yield f"host={first.folder}/socket port={PORT} dbname=postgres", Hidden(url)
    finally:
        first.run(_STOP.format(folder=first.folder))


def provision(owner: Agent, url: Hidden) -> Store:
    """A fresh schema on a server of the run's own, for a login role with a fresh password."""
    schema, password = f"race_{secrets.token_hex(4)}", secrets.token_hex(24)
    role = "DO $$ BEGIN IF to_regrole('{0}') IS NULL THEN CREATE ROLE {0} LOGIN; END IF; END $$".format(ROLE)
    execute(owner, role)
    execute(owner, f"ALTER ROLE {ROLE} PASSWORD '{password}'")
    execute(owner, render_provisioning_sql(schema, ROLE))
    return Store(schema, url, Hidden(password))


def execute(owner: Agent, sql: str, *params: Any) -> list[list[str | None]]:
    return owner.ask("sql", sql=sql, params=list(params) or None)["rows"]


def changed_functions(owner: Agent, schema: str) -> set[str]:
    """The functions of a schema whose body is not the one the library ships."""
    shipped = dict(_FUNCTION.findall(render_provisioning_sql(schema, ROLE)))
    stored = dict(
        execute(
            owner,
            "SELECT p.proname, p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = %s",
            schema,
        )
    )
    return {name for name in shipped.keys() | stored.keys() if shipped.get(name) != stored.get(name)}


class Pair:
    """A coordinator on each host, and on each host a driver of the OTHER
    host's coordinator, so that every request crosses the link."""

    def __init__(self, hosts: tuple[Host, Host], store: Store, *, tls: bool) -> None:
        self.hosts, self.store, self._tls = hosts, store, tls
        self._agents: list[Agent] = []
        self._tag = secrets.token_hex(3)
        self.coordinators: dict[str, Agent] = {}
        self.drivers: dict[str, Agent] = {}

    def open(self) -> None:
        first, second = self.hosts
        self.coordinators[first.label] = self._bound(first)
        self.coordinators[second.label] = self._bound(second, first=self.pin)
        self.drivers = {on.label: self.client(on, "drive", at) for on, at in ((first, second), (second, first))}

    def _bound(self, host: Host, **more: Any) -> Agent:
        agent = self.serve(host, **more)
        if agent.hello.get("outcome") != "bound":
            raise HostFailed(f"{agent.name}: {agent.hello.get('refused') or 'it did not start a coordinator'}")
        return agent

    @property
    def pin(self) -> dict[str, str]:
        """The first coordinator's pin, which the second one's names."""
        return self.coordinators[self.hosts[0].label].hello["pin"].reveal()

    def serve(self, host: Host, name: str = "coordinator", **more: Any) -> Agent:
        arg = {"root": f"{host.folder}/{name}-{self._tag}/root", "environment": self.store.environment(host), **more}
        if self.store.password:
            arg |= {"password": self.store.password.reveal()}
        if self._tls:
            certs = f"{host.folder}/certs"
            arg |= {"bind": host.address.reveal(), "certificate": f"{certs}/server.pem", "key": f"{certs}/server.key"}
        return self._keep(Agent(host, "serve", **arg))

    def client(self, on: Host, role: str, at: Host) -> Agent:
        """A client on one host of the coordinator on another."""
        hello = self.coordinators[at.label].hello
        arg = {"address": at.address.reveal(), "port": hello["port"], "secret": hello["secret"].reveal()}
        if self._tls:
            arg |= {"ca": f"{on.folder}/certs/ca.pem"}
        return self._keep(Agent(on, role, root=f"{on.folder}/{role}-{self._tag}", **arg))

    def _keep(self, agent: Agent) -> Agent:
        self._agents.append(agent)
        return agent

    def close(self) -> None:
        """Clients first: a coordinator that stops while asked would look like a lost network."""
        for agent in reversed(self._agents):
            agent.close()


@contextmanager
def running_pair(hosts: tuple[Host, Host], store: Store, *, tls: bool) -> Iterator[Pair]:
    pair = Pair(hosts, store, tls=tls)
    try:
        pair.open()
        yield pair
    finally:
        pair.close()
