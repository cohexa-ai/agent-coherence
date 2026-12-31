# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The public-API manifest, computed by ``ccs.testing.public_api``.

The module ships in the wheel. A tool that checks code built on this package
runs it against the installed package to tell the public ``ccs`` names from
internal ones, and to find calls to registry members that change stored
state. These tests run it on this source tree, check its command line, and
check its rules on small trees whose answers are written here by hand.
``tests/test_built_wheel.py`` runs it from an installed wheel.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

import ccs
from ccs.testing import public_api as gen

_SRC = Path(__file__).resolve().parents[1] / "src"


def _write(root: Path, relative: str, body: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(body))


# ---------------------------------------------------------------------------
# The manifest of this package
# ---------------------------------------------------------------------------


def test_manifest_defaults_to_the_package_it_ships_in() -> None:
    """With no root given it reads the directory that holds the imported
    ``ccs``: ``site-packages`` for a wheel install, ``src`` here."""
    assert Path(ccs.__file__).resolve().parents[1] == _SRC, "this test must import ccs from this tree"
    assert gen.build_manifest() == gen.build_manifest(_SRC)


def test_manifest_names_real_public_symbols_and_writer_members() -> None:
    manifest = gen.build_manifest()
    assert manifest["format"] == 1
    modules = manifest["modules"]
    assert "CoherenceAdapterCore" in modules["ccs.adapters.base"]
    assert {"CoordinatorService", "CrashRecoveryConfig"} <= set(modules["ccs.coordinator.service"])
    assert "SCHEMA_USER_VERSION" in modules["ccs.coordinator.sqlite_registry"]
    assert "assert_cas_arbitration_one_winner" in modules["ccs.testing.backend_conformance.kit"]
    assert "build_manifest" in modules["ccs.testing.public_api"]
    assert "ccs.coordinator.postgres._vocab" not in modules
    assert "_take_writer_lock" not in modules["ccs.coordinator.sqlite_registry"]

    writers = set(manifest["registry_writer_members"])
    # Guarded by the read-only check, and one that writes SQL without it.
    assert {"commit_cas", "set_agent_state", "register_artifact", "effect_begin"} <= writers
    assert "record_foreign_write" in writers
    assert not {"get_artifact", "get_effect_record", "basis_rows", "get_state_map"} & writers


def test_a_root_without_a_ccs_package_is_refused(tmp_path: Path) -> None:
    with pytest.raises(gen.ManifestError, match="no ccs package"):
        gen.build_manifest(tmp_path)


# ---------------------------------------------------------------------------
# The command line: python -m ccs.testing.public_api
# ---------------------------------------------------------------------------


def _small_tree(root: Path) -> Path:
    _write(root, "ccs/__init__.py", "")
    _write(root, "ccs/coordinator/sqlite_registry.py", _REGISTRY)
    _write(root, "ccs/coordinator/registry_protocol.py", _PROTOCOL)
    return root


def test_main_prints_the_manifest_on_stdout(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    src = _small_tree(tmp_path / "src")
    assert gen.main(["--src-root", str(src)]) == 0
    out, err = capsys.readouterr()
    assert json.loads(out) == gen.build_manifest(src)
    assert out == gen.render(gen.build_manifest(src))
    assert err == ""


def test_main_writes_the_manifest_to_output_and_prints_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    src = _small_tree(tmp_path / "src")
    output = tmp_path / "public_api.json"
    assert gen.main(["--src-root", str(src), "--output", str(output)]) == 0
    assert output.read_text(encoding="utf-8") == gen.render(gen.build_manifest(src))
    assert json.loads(output.read_text(encoding="utf-8"))["registry_writer_members"][:2] == [
        "a_formatted_table",
        "deletes",
    ]
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("broken", ["no_registry", "syntax_error", "bad_all"])
def test_main_exits_1_when_the_sources_cannot_be_read(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], broken: str
) -> None:
    src = _small_tree(tmp_path / "src")
    if broken == "no_registry":
        (src / "ccs/coordinator/sqlite_registry.py").unlink()
    elif broken == "syntax_error":
        _write(src, "ccs/broken.py", "def (:\n")
    else:
        _write(src, "ccs/odd.py", "__all__ = names()\n")
    output = tmp_path / "public_api.json"
    assert gen.main(["--src-root", str(src), "--output", str(output)]) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err.strip(), "the reason goes to stderr"
    assert not output.exists(), "no manifest is written when it cannot be built"


def test_main_exits_1_when_the_output_cannot_be_written(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    src = _small_tree(tmp_path / "src")
    output = tmp_path / "missing-directory" / "public_api.json"
    assert gen.main(["--src-root", str(src), "--output", str(output)]) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert str(output) in err


def test_main_exits_2_on_an_argument_it_does_not_understand(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exited:
        gen.main(["--check"])
    assert exited.value.code == 2
    assert "unrecognized arguments" in capsys.readouterr().err


def test_module_runs_as_a_script_from_outside_the_checkout(tmp_path: Path) -> None:
    """``python -m`` imports only ``ccs`` and ``ccs.testing`` before it runs,
    so it starts without a warning about a module imported twice."""
    env = {**os.environ, "PYTHONPATH": str(_SRC)}
    proc = subprocess.run(
        [sys.executable, "-m", "ccs.testing.public_api"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stderr == ""
    assert json.loads(proc.stdout) == gen.build_manifest(_SRC)


# ---------------------------------------------------------------------------
# Public names: __all__ where a module declares it, else its own public names
# ---------------------------------------------------------------------------


def test_public_names_follow_all_then_own_definitions(tmp_path: Path) -> None:
    _write(tmp_path, "ccs/__init__.py", '__version__ = "1"\n')
    _write(
        tmp_path,
        "ccs/declared.py",
        """\
        from os import path
        __all__ = ["Exported", "path"]
        class Exported: ...
        class NotListed: ...
        """,
    )
    _write(
        tmp_path,
        "ccs/undeclared.py",
        """\
        import json
        from typing import Any
        LIMIT = 3
        limit_hint: int = 4
        _hidden = 5
        def run() -> None: ...
        async def arun() -> None: ...
        class Thing: ...
        def _helper() -> None: ...
        if True:
            CONDITIONAL = 1
        """,
    )
    _write(tmp_path, "ccs/_private.py", "PUBLIC_LOOKING = 1\n")
    _write(tmp_path, "ccs/_internal/__init__.py", "")
    _write(tmp_path, "ccs/_internal/inner.py", "VISIBLE = 1\n")
    _write(tmp_path, "ccs/pkg/__init__.py", '__all__ = ["sub"]\n')
    _write(tmp_path, "ccs/pkg/__main__.py", "MAIN = 1\n")

    assert gen.public_modules(tmp_path) == {
        "ccs": [],
        "ccs.declared": ["Exported", "path"],
        "ccs.pkg": ["sub"],
        "ccs.undeclared": ["CONDITIONAL", "LIMIT", "Thing", "arun", "limit_hint", "run"],
    }


@pytest.mark.parametrize(
    "declaration",
    ['__all__ = names()\n', '__all__ = ["a", 1]\n', '__all__ = ["a"]\n__all__ += extra\n'],
)
def test_an_all_that_is_not_a_list_of_names_is_refused(tmp_path: Path, declaration: str) -> None:
    """Cannot tell is refused: a guessed surface would let a check pass names
    the module never declared, or reject ones it did."""
    _write(tmp_path, "ccs/__init__.py", "")
    _write(tmp_path, "ccs/odd.py", declaration)
    with pytest.raises(gen.ManifestError, match="ccs.odd"):
        gen.public_modules(tmp_path)


def test_an_extended_all_counts_every_listed_name(tmp_path: Path) -> None:
    _write(tmp_path, "ccs/__init__.py", "")
    _write(tmp_path, "ccs/grown.py", '__all__ = ["a"]\n__all__ += ["b"]\n__all__.extend(["c"])\n')
    assert gen.public_modules(tmp_path)["ccs.grown"] == ["a", "b", "c"]


# ---------------------------------------------------------------------------
# Registry writer members: anything that can change stored state
# ---------------------------------------------------------------------------

_REGISTRY = """\
    SCHEMA = "CREATE TABLE t (x)"

    def _upsert(conn, value):
        conn.execute(
            f\"\"\"
            INSERT INTO t (x) VALUES ({value})
            \"\"\"
        )

    def _select(conn):
        return conn.execute("SELECT x FROM t").fetchall()

    class SqliteArtifactRegistry:
        def _guard_writable(self):
            pass

        def guarded(self):
            self._guard_writable()

        def through_a_private_method(self):
            self._write_row()

        def _write_row(self):
            self._conn.execute("UPDATE t SET x = 1")

        def through_a_module_helper(self, value):
            _upsert(self._conn, value)

        def in_a_transaction(self):
            with self._durable_txn():
                pass

        def deletes(self):
            self._conn.execute("delete from t")

        def a_formatted_table(self, table):
            # Neither literal part of the f-string writes on its own.
            self._conn.execute(f"UPDATE {table} SET x = 1")

        def reads(self):
            \"\"\"Runs no DELETE FROM t: the docstring is prose, not a statement.\"\"\"
            return _select(self._conn)

        @property
        def a_property(self):
            return 1

        def _private_writer(self):
            self._guard_writable()
    """

_PROTOCOL = """\
    from typing import Protocol

    class RegistryBase(Protocol):
        def guarded(self): ...
        def reads(self): ...
        def only_in_the_protocol(self): ...

    class SqliteExtended(RegistryBase, Protocol):
        def deletes(self): ...

    class ForeignWriteDetection(Protocol):
        def reads(self): ...

    class EffectRecordStore(Protocol):
        def _private_member(self): ...

    class EffectLeaseStore(Protocol):
        def _private_member(self): ...

    class LivenessSweepStore(Protocol):
        def _private_member(self): ...

    class CoordinatorEpochStore(Protocol):
        def _private_member(self): ...

    class WriteAcquireStore(Protocol):
        def _private_member(self): ...

    class HeldCommitStore(Protocol):
        def _private_member(self): ...

    class Unrelated(Protocol):
        def not_a_registry_member(self): ...
    """


def test_writer_members_are_found_through_helpers_and_sql(tmp_path: Path) -> None:
    _write(tmp_path, "ccs/coordinator/sqlite_registry.py", _REGISTRY)
    _write(tmp_path, "ccs/coordinator/registry_protocol.py", _PROTOCOL)
    assert gen.registry_writer_members(tmp_path) == [
        "a_formatted_table",
        "deletes",
        "guarded",
        "in_a_transaction",
        # Declared by the registry contract but not on the reference class:
        # nothing proves it reads only, so it counts as a writer.
        "only_in_the_protocol",
        "through_a_module_helper",
        "through_a_private_method",
    ]


_CONSTANT_REGISTRY = """\
    from elsewhere import TABLE

    _UPSERT_SQL = (
        "INSERT INTO t (x) "
        "VALUES (?)"
    )
    _UPSERT_ONCE_SQL = _UPSERT_SQL + " ON CONFLICT DO NOTHING"
    _TABLE = "t"
    _DELETE_SQL = "DELETE FROM " + _TABLE
    _PURGE_SQL = "DELETE FROM " + TABLE
    _SET_NULL = "UPDATE t SET x = NULL"
    if TABLE:
        _RESET_SQL = "UPDATE t SET x = 0"
    else:
        _RESET_SQL = "SELECT 1"
    _READ_SQL = "SELECT x FROM t"
    _PERCENT_SQL = "DELETE FROM %s" % _TABLE
    _FORMAT_SQL = "DELETE FROM {}".format(_TABLE)

    class SqliteArtifactRegistry:
        _CLEAR_SQL = _SET_NULL + " WHERE x > 0"
        _PRUNE_SQL = "DELETE FROM t WHERE x < 0"

        def upserts(self, value):
            self._conn.execute(_UPSERT_ONCE_SQL, (value,))

        def through_a_helper(self):
            self._delete()

        def _delete(self):
            self._conn.execute(_DELETE_SQL)

        def purges(self):
            self._conn.execute(_PURGE_SQL)

        def clears(self):
            self._conn.execute(self._CLEAR_SQL)

        def resets(self):
            self._conn.execute(_RESET_SQL)

        def reads(self):
            return self._conn.execute(_READ_SQL).fetchall()

        def percent_formatted(self):
            self._conn.execute(_PERCENT_SQL)

        def format_called(self):
            self._conn.execute(_FORMAT_SQL)

        @classmethod
        def through_cls(cls, conn):
            conn.execute(cls._PRUNE_SQL)

        def through_the_class(self):
            self._conn.execute(SqliteArtifactRegistry._PRUNE_SQL)
    """


def test_writer_members_are_found_through_sql_held_in_constants(tmp_path: Path) -> None:
    """A statement kept in a module-level or class-level constant writes as
    one written inline does; a constant that only reads does not."""
    _write(tmp_path, "ccs/coordinator/sqlite_registry.py", _CONSTANT_REGISTRY)
    _write(tmp_path, "ccs/coordinator/registry_protocol.py", _PROTOCOL)
    assert gen.registry_writer_members(tmp_path) == [
        # A class-level constant built on a module-level one.
        "clears",
        # Declared by the registry contract but not on this class.
        "deletes",
        # Built with str.format: the template writes.
        "format_called",
        "guarded",
        "only_in_the_protocol",
        # Built with %: the template writes.
        "percent_formatted",
        # Joined with a name read from another module: the literal part writes.
        "purges",
        # Bound twice; one of the two statements writes.
        "resets",
        "through_a_helper",
        # A class-level constant read through cls and through the class name.
        "through_cls",
        "through_the_class",
        # A module-level constant built on another.
        "upserts",
    ]


def test_writer_analysis_refuses_a_tree_without_the_reference_registry(tmp_path: Path) -> None:
    _write(tmp_path, "ccs/coordinator/registry_protocol.py", _PROTOCOL)
    with pytest.raises(gen.ManifestError, match="sqlite_registry.py is missing"):
        gen.registry_writer_members(tmp_path)


def test_writer_analysis_refuses_a_renamed_registry_protocol(tmp_path: Path) -> None:
    """A protocol that moved would silently drop its members from the check."""
    _write(tmp_path, "ccs/coordinator/sqlite_registry.py", _REGISTRY)
    _write(tmp_path, "ccs/coordinator/registry_protocol.py", _PROTOCOL.replace("EffectRecordStore", "Effects"))
    with pytest.raises(gen.ManifestError, match="EffectRecordStore"):
        gen.registry_writer_members(tmp_path)
