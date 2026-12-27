# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A live helper for tests that bind as the coordinator's own role. It is not
a test module.

:func:`app_role_store` provisions a fresh schema as a fresh owner role that
cannot log in, granting to a fresh login role, as the provisioning guide
advises. It yields an :class:`AppRoleStore` that builds that role's URL, or
another login's, from the owner DSN in ``CCS_TEST_PG_DSN``, and it drops the
schema and every role it made afterwards, logins added through the store
included. Names carry a random tag, since roles are cluster-wide. The owner
DSN must be a superuser on a server that lets these logins in without a
password, as the Real Postgres job's server does.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from urllib.parse import quote, urlencode
from uuid import uuid4

import pytest

from ccs.coordinator.postgres import provisioning

DSN_VARIABLE = "CCS_TEST_PG_DSN"

# The parts of the owner DSN a role's URL keeps in its authority and path;
# every other key the owner DSN carries rides along in the query.
_URL_PARTS = ("user", "password", "host", "port", "dbname")


def owner_dsn() -> str:
    """The owner DSN, or a skip naming its variable; without the driver, a
    skip naming the extra."""
    dsn = os.environ.get(DSN_VARIABLE)
    if not dsn:
        pytest.skip(f"set {DSN_VARIABLE} (owner DSN) to run the coordinator-role tests")
    pytest.importorskip("psycopg", reason="the coordinator-role tests need the coherent-row extra")
    return dsn


@dataclass
class AppRoleStore:
    """A provisioned schema, its owner role and the login role it grants to."""

    owner_dsn: str
    schema: str
    owner_role: str
    app_role: str
    superuser: str = ""
    _logins: list[str] = field(default_factory=list)

    def url(self, user: str | None = None, **keys: str) -> str:
        """A ``postgresql://`` URL for ``user`` (the app role by default) on
        the owner DSN's server and database, with no password, carrying the
        owner DSN's other keys and then ``keys``."""
        from psycopg.conninfo import conninfo_to_dict  # noqa: PLC0415 - the live half needs the extra

        parts = conninfo_to_dict(self.owner_dsn)
        port = f":{parts['port']}" if parts.get("port") else ""
        authority = f"{quote(user or self.app_role)}@{parts.get('host', '')}{port}"
        query = urlencode({**{k: v for k, v in parts.items() if k not in _URL_PARTS}, **keys}, quote_via=quote)
        return f"postgresql://{authority}/{quote(parts.get('dbname', ''))}" + (f"?{query}" if query else "")

    def run(self, *statements: str) -> None:
        """Each statement in turn on one autocommit connection of the owner
        DSN, so a ``SET ROLE`` holds for the statements after it."""
        import psycopg  # noqa: PLC0415 - the live half needs the extra

        with psycopg.connect(self.owner_dsn, autocommit=True) as conn:
            for statement in statements:
                conn.execute(statement)

    def add_login(self, attributes: str = "") -> str:
        """A fresh login role, created with ``attributes`` (``SUPERUSER``, say)
        and dropped with the store."""
        name = f"{self.app_role}_login{len(self._logins)}"
        self._logins.append(name)
        self.run(f"CREATE ROLE {name} LOGIN {attributes}")
        return name


@contextmanager
def app_role_store(dsn: str) -> Iterator[AppRoleStore]:
    """A freshly provisioned schema granting to a fresh login role, dropped
    with its roles afterwards, whatever the test did in between."""
    tag = uuid4().hex[:10]
    store = AppRoleStore(dsn, f"ccs_role_it_{tag}", f"ccs_owner_{tag}", f"ccs_app_{tag}")
    try:
        _provision(store)
        yield store
    finally:
        _drop(store)


def _provision(store: AppRoleStore) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra
    from psycopg import sql  # noqa: PLC0415

    with psycopg.connect(store.owner_dsn, autocommit=True) as conn, conn.cursor() as cur:
        store.superuser = cur.execute("SELECT session_user").fetchone()[0]
        cur.execute(f"CREATE ROLE {store.owner_role} NOLOGIN")
        database = sql.Identifier(conn.info.dbname)
        cur.execute(sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(database, sql.Identifier(store.owner_role)))
        cur.execute(f"CREATE ROLE {store.app_role} LOGIN")
        cur.execute(f"SET ROLE {store.owner_role}")
        cur.execute(provisioning.render_provisioning_sql(store.schema, store.app_role))
        cur.execute("RESET ROLE")


def _drop(store: AppRoleStore) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra
    from psycopg import sql  # noqa: PLC0415

    roles = [*store._logins, store.app_role, store.owner_role]  # noqa: SLF001 - the store's own logins
    with psycopg.connect(store.owner_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {store.schema} CASCADE")
        cur.execute("SELECT rolname FROM pg_catalog.pg_roles WHERE rolname = ANY(%s)", (roles,))
        present = [name for (name,) in cur.fetchall()]
        if store.owner_role in present:
            database = sql.Identifier(conn.info.dbname)
            cur.execute(
                sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(database, sql.Identifier(store.owner_role))
            )
        for role in present:
            cur.execute(f"DROP OWNED BY {role}")
        for role in present:
            cur.execute(f"DROP ROLE {role}")
