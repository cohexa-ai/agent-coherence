# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A live helper for tests that dump a store and restore it elsewhere. It is
not a test module.

Each tool must be of the server's own major version: ``pg_dump`` refuses a
server of a later one, and a dump from another version is not the one an
operator's tools would write. The Real Postgres job puts wrappers on ``PATH``
that run the database container's own tools. A tool that is missing, or of
another major version, fails the test rather than skipping it: the tests that
call this helper have already found the owner DSN, so a skip would hide a dump
that never ran. A tool gets the DSN's password through its environment, never
its arguments, which other users can read in the process list.

:func:`scratch_database` makes an empty database beside the owner DSN's and
drops it afterwards, ending its connections first. Inside
:func:`tests.coordinator._pg_app_role.app_role_store`, it must be the inner
context: a role that holds privileges in a database cannot be dropped.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

import pytest

PLAIN = "p"
CUSTOM = "c"
# Generous for a schema of a few rows, yet bounded: a wrapper whose container
# is gone must not hold the job until its timeout.
_TOOL_SECONDS = 120
_VERSION = re.compile(r"\(PostgreSQL\) (\d+)")


def server_major(dsn: str) -> int:
    """The major version of the server ``dsn`` reaches."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn) as conn:
        return conn.info.server_version // 10000


def require_client_tool(name: str, major: int) -> str:
    """The path of ``name`` on ``PATH``; the test fails unless it is there
    and reports major version ``major``."""
    path = shutil.which(name)
    if path is None:
        pytest.fail(f"{name} is not on PATH: the dump tests need the server's own client tools ({major})")
    answer = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=_TOOL_SECONDS, check=False)
    found = _VERSION.search(answer.stdout)
    if answer.returncode != 0 or found is None or int(found.group(1)) != major:
        pytest.fail(f"{name} on PATH is not of the server's major version {major}: {answer.stdout.strip()!r}")
    return path


def dump_schema(dsn: str, schema: str, dump_format: str) -> bytes:
    """``schema`` dumped, owners and grants included, in ``dump_format``
    (:data:`PLAIN` or :data:`CUSTOM`)."""
    tool = require_client_tool("pg_dump", server_major(dsn))
    dbname, env = _tool_connection(dsn)
    return _run([tool, f"--format={dump_format}", f"--schema={schema}", dbname], b"", env)


def restore(dsn: str, dump: bytes, dump_format: str) -> None:
    """``dump`` restored into the database ``dsn`` names, in one transaction
    that stops at the first error."""
    major = server_major(dsn)
    dbname, env = _tool_connection(dsn)
    if dump_format == PLAIN:
        # Without -f the single transaction does not apply, and without
        # ON_ERROR_STOP a failed statement still commits the rest.
        tool = require_client_tool("psql", major)
        argv = [tool, "-X", "-q", "-v", "ON_ERROR_STOP=1", "--single-transaction", "-f", "-", dbname]
    else:
        argv = [require_client_tool("pg_restore", major), "--single-transaction", dbname]
    _run(argv, dump, env)


def _tool_connection(dsn: str) -> tuple[str, dict[str, str]]:
    """The ``--dbname`` argument for ``dsn`` without its password, and the
    environment that carries the password to the tool instead."""
    from psycopg.conninfo import conninfo_to_dict, make_conninfo  # noqa: PLC0415 - the live half needs the extra

    params = conninfo_to_dict(dsn)
    password = params.pop("password", None)
    env = dict(os.environ)
    if password is not None:
        env["PGPASSWORD"] = str(password)
    return f"--dbname={make_conninfo('', **params)}", env


def _run(argv: list[str], stdin: bytes, env: dict[str, str]) -> bytes:
    """``argv``'s standard output, run with ``env``; the test fails on any
    other exit than 0."""
    answer = subprocess.run(argv, input=stdin, env=env, capture_output=True, timeout=_TOOL_SECONDS, check=False)
    if answer.returncode != 0:
        pytest.fail(f"{argv[0]} exited {answer.returncode}: {answer.stderr.decode(errors='replace')[-2000:]}")
    return answer.stdout


@contextmanager
def scratch_database(dsn: str) -> Iterator[str]:
    """The owner DSN of a new, empty database on ``dsn``'s server, dropped
    afterwards whatever the test did, its connections ended first."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra
    from psycopg.conninfo import make_conninfo  # noqa: PLC0415

    name = f"ccs_db_it_{uuid4().hex[:10]}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {name}")
    try:
        yield make_conninfo(dsn, dbname=name)
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
