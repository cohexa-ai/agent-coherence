# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Build the wheel and look inside it, then run the packaged kit from an install.

``tests/test_packaging_data_files.py`` checks what ``pyproject.toml`` declares.
This module checks the artifact itself: the wheel carries the Apache-2.0
licence, the Unicode licence of the fold table, the public-API manifest
generator and the backend conformance kit; the kit runs from an installed
wheel, outside the checkout, with no pytest; and the generator computes the
manifest from that install.

The wheel is built from a copy of the tree, without build isolation, so
nothing is written into the checkout and no index is reached.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import textwrap
import zipfile
from pathlib import Path

import pytest

from ccs.testing import public_api

pytestmark = pytest.mark.serial

_REPO_ROOT = Path(__file__).resolve().parents[1]
_BUILD_FILES = ("pyproject.toml", "README.md", "LICENSE")


@pytest.fixture(scope="module")
def built_wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    pytest.importorskip("setuptools", minversion="77", reason="the build backend reads PEP 639 licence fields")
    project = tmp_path_factory.mktemp("project")
    for name in _BUILD_FILES:
        shutil.copy2(_REPO_ROOT / name, project / name)
    shutil.copytree(
        _REPO_ROOT / "src",
        project / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.egg-info", "*.pyc"),
    )
    out = tmp_path_factory.mktemp("dist")
    proc = subprocess.run(
        [sys.executable, "-c", "import sys; from setuptools import build_meta; print(build_meta.build_wheel(sys.argv[1]))",
         str(out)],
        cwd=project,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert proc.returncode == 0, proc.stderr
    return out / proc.stdout.strip().splitlines()[-1]


def _dist_info(names: list[str]) -> str:
    (dist_info,) = {name.split("/", 1)[0] for name in names if name.split("/", 1)[0].endswith(".dist-info")}
    return dist_info


def test_wheel_carries_its_licences_and_the_public_api_generator(built_wheel: Path) -> None:
    with zipfile.ZipFile(built_wheel) as wheel:
        names = wheel.namelist()
        dist_info = _dist_info(names)
        assert wheel.read(f"{dist_info}/licenses/LICENSE") == (_REPO_ROOT / "LICENSE").read_bytes()
        assert "ccs/core/fold_data/LICENSE-UNICODE" in names
        assert "ccs/testing/public_api.py" in names
        assert "ccs/testing/backend_conformance/kit.py" in names
        metadata = wheel.read(f"{dist_info}/METADATA").decode()
    assert "License-Expression: Apache-2.0" in metadata.splitlines()
    assert "License-File: LICENSE" in metadata.splitlines()


_RUN_THE_KIT = textwrap.dedent(
    """\
    import importlib.util, json, sys, tempfile
    from pathlib import Path

    import ccs
    from ccs.testing.backend_conformance import kit

    results = {"ccs": ccs.__file__, "pytest": importlib.util.find_spec("pytest") is not None}
    arms = {
        "sqlite": (kit.SqliteFactory, kit.RestartDeclaration.SURVIVES),
        "in_memory": (lambda _store: kit.InMemoryFactory(), kit.RestartDeclaration.LOST),
    }
    scenarios = (
        kit.assert_cas_arbitration_one_winner,
        kit.assert_single_writer_under_contention,
        lambda factory: kit.assert_declared_restart_survival(factory, declared),
    )
    for name, (make_factory, declared) in arms.items():
        for scenario in scenarios:
            # A fresh store for every scenario, as the repository's runner gives.
            with tempfile.TemporaryDirectory() as store:
                factory = make_factory(Path(store))
                try:
                    scenario(factory)
                finally:
                    factory.close_all()
        results[name] = "passed"
    print(json.dumps(results))
    """
)


@pytest.fixture(scope="module")
def installed_venv(built_wheel: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A fresh venv with the wheel installed, no dependencies and no pytest."""
    venv = tmp_path_factory.mktemp("installed") / "venv"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(venv)], check=True, timeout=300)
    python = venv / "bin" / "python"
    # Without PYTHONPATH: a checkout's src/ on it, holding the egg-info an
    # editable install writes, makes pip read the wheel as already installed.
    install = subprocess.run(
        [sys.executable, "-m", "pip", "--python", str(python), "install", "--no-index", "--no-deps",
         "--disable-pip-version-check", str(built_wheel)],
        env=_env_without_pythonpath(),
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert install.returncode == 0, install.stderr
    assert list(venv.glob("lib/python*/site-packages/ccs/__init__.py")), install.stdout
    return venv


def _env_without_pythonpath() -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}


def _run_outside_the_checkout(venv: Path, where: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Run the venv's ``python -I`` from ``where``, a directory with no source
    in it, with no PYTHONPATH: what imports is the installed wheel."""
    where.mkdir()
    return subprocess.run(
        [str(venv / "bin" / "python"), "-I", *args],
        cwd=where,
        env=_env_without_pythonpath(),
        capture_output=True,
        text=True,
        timeout=300,
    )


def test_packaged_kit_runs_from_an_installed_wheel_outside_the_checkout(
    installed_venv: Path, tmp_path: Path
) -> None:
    proc = _run_outside_the_checkout(installed_venv, tmp_path / "elsewhere", "-c", _RUN_THE_KIT)
    assert proc.returncode == 0, proc.stderr
    results = json.loads(proc.stdout.strip().splitlines()[-1])
    assert Path(results["ccs"]).resolve().is_relative_to(installed_venv.resolve()), results["ccs"]
    assert "site-packages" in Path(results["ccs"]).parts
    assert results["pytest"] is False
    assert results["sqlite"] == results["in_memory"] == "passed"


def test_public_api_manifest_is_computed_from_an_installed_wheel(installed_venv: Path, tmp_path: Path) -> None:
    """The generator reads the sources the wheel put in site-packages, with
    none of the package's dependencies installed, and finds the surface the
    source tree has."""
    proc = _run_outside_the_checkout(installed_venv, tmp_path / "elsewhere", "-m", "ccs.testing.public_api")
    assert proc.returncode == 0, proc.stderr
    manifest = json.loads(proc.stdout)
    assert manifest["format"] == 1
    assert "ccs" in manifest["modules"]
    assert manifest["registry_writer_members"], "no registry writer members were found"
    assert manifest == public_api.build_manifest(_REPO_ROOT / "src")
