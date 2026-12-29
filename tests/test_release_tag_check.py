# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What a ``v*`` tag is allowed to publish, and how.

``tools/check_release_tag.py`` decides; the two workflows act on its answer:

* a tag must name the package version exactly, and a ``.devN`` version is
  refused outright -- it is a snapshot of an unreleased branch;
* ``aN`` / ``bN`` / ``rcN`` go to PyPI (pip skips them unless asked) and
  become a GitHub *pre-release*;
* ``publish-mcp.yml`` reads that flag back from the GitHub release and keeps
  pre-releases off the MCP Registry;
* only a final release at or above every final release tag in the repository
  is marked Latest, decided after the PyPI publish in a job that can only
  read, just before the GitHub release is created, and
  only the latest release reaches the MCP Registry, so a fix released on an
  older support line leaves the newer line in place, even when both are
  tagged close together;
* a ``release/X.Y.x`` support line keeps the stored-format versions of its
  base release ``vX.Y.0``.

The tool is loaded by file path (``tools/`` is not a package). The workflow
wiring is read from the YAML itself, and the registry workflow's resolve step
is executed under bash with ``gh`` stubbed -- a copy of either would keep
passing after the real file changed.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import textwrap
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[1]
_TOOL = _REPO_ROOT / "tools" / "check_release_tag.py"
_RELEASE_WORKFLOW = _REPO_ROOT / ".github" / "workflows" / "release.yml"
_MCP_WORKFLOW = _REPO_ROOT / ".github" / "workflows" / "publish-mcp.yml"
_RESOLVE_STEP = "Resolve the released tag"
_SYNC_STEP = "Sync server.json version to the released tag"


def _import_tool():
    spec = importlib.util.spec_from_file_location("check_release_tag", _TOOL)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    # Registered before exec: @dataclass looks its module up in sys.modules.
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


tool = _import_tool()


# ---------------------------------------------------------------------------
# classify_release
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("version", ["0.15.0", "0.8.4.1", "0.15.0.post1", "1.0.0"])
def test_final_version_passes_as_a_final_release(version: str) -> None:
    kind = tool.classify_release(f"v{version}", version)
    assert kind.version == version
    assert kind.is_prerelease is False


@pytest.mark.parametrize("version", ["0.15.0a1", "0.15.0b2", "0.15.0rc1", "0.8.0a1"])
def test_alpha_beta_rc_pass_as_a_prerelease(version: str) -> None:
    assert tool.classify_release(f"v{version}", version).is_prerelease is True


@pytest.mark.parametrize("version", ["0.15.0.dev0", "0.15.0rc1.dev0", "0.15.0.post1.dev3"])
def test_dev_version_is_refused_even_when_the_tag_matches(version: str) -> None:
    with pytest.raises(tool.ReleaseTagError, match="development version"):
        tool.classify_release(f"v{version}", version)


@pytest.mark.parametrize(
    ("tag", "version"),
    [
        # Tagging the release before the version bump is committed.
        ("v0.15.0", "0.15.0.dev0"),
        ("v0.15.0rc1", "0.15.0"),
        ("0.15.0", "0.15.0"),
        ("v0.15.0-rc1", "0.15.0rc1"),
    ],
)
def test_tag_that_does_not_name_the_version_is_refused(tag: str, version: str) -> None:
    with pytest.raises(tool.ReleaseTagError, match="does not match package version"):
        tool.classify_release(tag, version)


def test_unparseable_version_is_refused() -> None:
    with pytest.raises(tool.ReleaseTagError, match="not a valid PEP 440 version"):
        tool.classify_release("vnext", "next")


# ---------------------------------------------------------------------------
# main(): exit code and the GITHUB_OUTPUT line
# ---------------------------------------------------------------------------


def _package_init(tmp_path: Path, version: str) -> Path:
    path = tmp_path / "__init__.py"
    path.write_text(f'"""pkg."""\n\n__version__ = "{version}"\n')
    return path


#: _run_main's default remote: the tag that runs and one older final release.
_OWN_TAG_AND_AN_OLDER_ONE = ("own", "v0.14.1")


def _run_main(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    tag: str,
    version: str,
    remote_tags: Sequence[str] | None = _OWN_TAG_AND_AN_OLDER_ONE,
    extra_args: tuple[str, ...] = (),
) -> tuple[int, str]:
    """Run main() with the remote's tags stubbed; None stubs an unreadable list."""
    if remote_tags is _OWN_TAG_AND_AN_OLDER_ONE:
        remote_tags = [tag, "v0.14.1"]
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("GITHUB_REPOSITORY", "example/agent-coherence")
    monkeypatch.setattr(tool, "fetch_release_tags", lambda _repo: remote_tags)
    argv = ["--tag", tag, "--package-init", str(_package_init(tmp_path, version)), *extra_args]
    code = tool.main(argv)
    return code, output.read_text()


@pytest.mark.parametrize(
    ("tag", "version", "expected"),
    [("v0.15.0", "0.15.0", "false"), ("v0.15.0rc1", "0.15.0rc1", "true")],
)
def test_main_writes_the_prerelease_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tag: str, version: str, expected: str
) -> None:
    code, output = _run_main(tmp_path, monkeypatch, tag=tag, version=version)
    assert code == 0
    assert f"prerelease={expected}\n" in output


# ---------------------------------------------------------------------------
# Latest: a final release at or above every final release tag of the remote
# ---------------------------------------------------------------------------

# The tags GitHub held when this was written, oldest-style ones included:
# v01..v03 predate the X.Y.Z scheme and parse as versions 1, 2 and 3, so they
# must not count as releases or no release would ever be marked Latest again.
_REAL_TAGS = ["v03", "v02", "v01", "v0.16.1", "v0.16.0", "v0.8.4.1", "v0.8.0a1"]


@pytest.mark.parametrize(
    ("tag", "remote_tags", "expected"),
    [
        ("v0.17.0", ["v0.17.0", "v0.16.1"], "true"),
        ("v1.0.0", ["v1.0.0", "v0.16.1"], "true"),
        # A re-run of the release that is already the newest keeps the mark.
        ("v0.16.1", ["v0.16.1", "v0.16.0"], "true"),
        # A fix on an older support line, released after a newer line.
        ("v0.16.2", ["v0.17.0", "v0.16.2", "v0.16.1"], "false"),
        # The same fix while the newer line is tagged but not yet released:
        # GitHub's Latest still names v0.18.1, the tags already show v0.19.0.
        ("v0.18.2", ["v0.19.0", "v0.18.2", "v0.18.1"], "false"),
        ("v0.8.4.1", ["v0.16.1", "v0.8.4.1"], "false"),
        # Newer pre-releases and dev tags do not hold a final release back.
        ("v0.17.0", ["v0.18.0rc1", "v0.18.0.dev0", "v0.17.0", "v0.16.1"], "true"),
        # A newer post-release does; the post-release itself is the newest.
        ("v0.16.1", ["v0.16.1.post1", "v0.16.1"], "false"),
        ("v0.16.1.post1", ["v0.16.1.post1", "v0.16.1"], "true"),
        # Tags that are no X.Y.Z release version are skipped.
        ("v0.17.0", [*_REAL_TAGS, "v0.17.0", "v1", "v2.0", "v1.0.0-rc1", "plugin-v9.0.0"], "true"),
        # Cannot tell is not latest: no tag list, or one without this tag.
        ("v0.17.0", None, "false"),
        ("v0.17.0", [], "false"),
        ("v0.17.0", ["v0.16.1"], "false"),
    ],
)
def test_main_marks_latest_only_at_or_above_every_final_release_tag(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    tag: str,
    remote_tags: list[str] | None,
    expected: str,
) -> None:
    code, output = _run_main(
        tmp_path, monkeypatch, tag=tag, version=tag[1:], remote_tags=remote_tags
    )
    assert code == 0
    assert output.splitlines() == ["prerelease=false", f"latest={expected}"]


def test_main_never_marks_a_prerelease_latest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GitHub cannot mark a pre-release Latest; asking it to would fail the release."""
    code, output = _run_main(
        tmp_path,
        monkeypatch,
        tag="v0.18.0rc1",
        version="0.18.0rc1",
        remote_tags=["v0.18.0rc1", "v0.17.0"],
    )
    assert code == 0
    assert output.splitlines() == ["prerelease=true", "latest=false"]


def _no_lookup(_repo: str) -> list[str] | None:
    raise AssertionError("nothing may be looked up here")


def test_main_without_a_repository_does_not_mark_latest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    monkeypatch.setattr(tool, "fetch_release_tags", _no_lookup)
    code = tool.main(["--tag", "v0.17.0", "--package-init", str(_package_init(tmp_path, "0.17.0"))])
    assert code == 0
    assert output.read_text().splitlines() == ["prerelease=false", "latest=false"]
    assert "::warning::" in capsys.readouterr().out


@pytest.mark.parametrize(
    "remote_tags",
    [
        pytest.param(None, id="tags-unreadable"),
        pytest.param(["v0.16.1"], id="own-tag-missing"),
    ],
)
def test_main_warns_when_it_cannot_tell_whether_the_release_is_latest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    remote_tags: list[str] | None,
) -> None:
    """A skipped Latest mark also skips the MCP Registry publish, so a run that
    could not tell must say so as a workflow annotation, not a plain log line."""
    code, output = _run_main(
        tmp_path, monkeypatch, tag="v0.17.0", version="0.17.0", remote_tags=remote_tags
    )
    assert code == 0
    assert output.splitlines() == ["prerelease=false", "latest=false"]
    warnings = [line for line in capsys.readouterr().out.splitlines() if line.startswith("::warning::")]
    assert len(warnings) == 1
    assert "not marked Latest" in warnings[0]


def test_main_below_a_newer_release_says_so_without_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An older-line fix is expected to stay unmarked; that is no warning."""
    code, output = _run_main(
        tmp_path,
        monkeypatch,
        tag="v0.16.2",
        version="0.16.2",
        remote_tags=["v0.17.0", "v0.16.2"],
    )
    assert code == 0
    assert output.splitlines() == ["prerelease=false", "latest=false"]
    out = capsys.readouterr().out
    assert "::warning::" not in out
    assert "v0.17.0" in out


@pytest.mark.parametrize(("tag", "expected"), [("v0.17.0", "false"), ("v0.17.0rc1", "true")])
def test_main_with_no_latest_checks_the_tag_and_looks_nothing_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tag: str, expected: str
) -> None:
    """The build job only gates the tag; the release job decides Latest later."""
    monkeypatch.setattr(tool, "fetch_release_tags", _no_lookup)
    code, output = _run_main(
        tmp_path, monkeypatch, tag=tag, version=tag[1:], extra_args=("--no-latest",)
    )
    assert code == 0
    assert output.splitlines() == [f"prerelease={expected}"]


def test_main_with_no_latest_still_refuses_a_bad_tag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tool, "fetch_release_tags", _no_lookup)
    code, output = _run_main(
        tmp_path, monkeypatch, tag="v0.17.0", version="0.17.0.dev0", extra_args=("--no-latest",)
    )
    assert code == 1
    assert output == ""


_GH_TAGS_STUB = textwrap.dedent(
    """\
    #!/usr/bin/env bash
    echo "$*" >> "$AC_STUB_GH_LOG"
    if [ -n "${AC_STUB_GH_FAIL:-}" ]; then
      echo "HTTP 404: Not Found" >&2
      exit 1
    fi
    for tag in $AC_STUB_TAGS; do
      printf '%s\\n' "$tag"
    done
    """
)


def _stub_gh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **env: str) -> Path:
    stub_bin = tmp_path / "bin"
    stub_bin.mkdir()
    (stub_bin / "gh").write_text(_GH_TAGS_STUB)
    (stub_bin / "gh").chmod(0o755)
    gh_log = tmp_path / "gh.log"
    gh_log.touch()
    monkeypatch.setenv("PATH", f"{stub_bin}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("AC_STUB_GH_LOG", str(gh_log))
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return gh_log


@pytest.mark.skipif(shutil.which("bash") is None, reason="the gh stub is a bash script")
def test_tag_lookup_lists_every_tag_page_of_the_repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gh_log = _stub_gh(tmp_path, monkeypatch, AC_STUB_TAGS="v0.17.0 v0.16.1 v03")
    assert tool.fetch_release_tags("example/agent-coherence") == ["v0.17.0", "v0.16.1", "v03"]
    assert gh_log.read_text().splitlines() == [
        "api --paginate repos/example/agent-coherence/tags?per_page=100 --jq .[].name"
    ]


@pytest.mark.skipif(shutil.which("bash") is None, reason="the gh stub is a bash script")
def test_tag_lookup_that_fails_is_unknown(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_gh(tmp_path, monkeypatch, AC_STUB_GH_FAIL="1", AC_STUB_TAGS="v0.17.0")
    assert tool.fetch_release_tags("example/agent-coherence") is None


def test_tag_lookup_without_gh_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tool.shutil, "which", lambda _name: None)
    assert tool.fetch_release_tags("example/agent-coherence") is None


@pytest.mark.skipif(shutil.which("bash") is None, reason="the gh stub is a bash script")
@pytest.mark.parametrize(
    "env",
    [{"AC_STUB_GH_FAIL": "1", "AC_STUB_TAGS": ""}, {"AC_STUB_TAGS": ""}],
    ids=["gh-fails", "gh-answers-nothing"],
)
def test_main_with_a_failed_lookup_releases_without_the_latest_mark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env: dict[str, str]
) -> None:
    """The real lookup path end to end: the tag still releases, unmarked."""
    _stub_gh(tmp_path, monkeypatch, **env)
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("GITHUB_REPOSITORY", "example/agent-coherence")
    code = tool.main(["--tag", "v0.17.0", "--package-init", str(_package_init(tmp_path, "0.17.0"))])
    assert code == 0
    assert output.read_text().splitlines() == ["prerelease=false", "latest=false"]


@pytest.mark.parametrize(
    ("tag", "version"),
    [("v0.15.0.dev0", "0.15.0.dev0"), ("v0.15.0", "0.15.0.dev0")],
)
def test_main_fails_and_writes_no_output_for_a_refused_tag(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tag: str,
    version: str,
) -> None:
    code, output = _run_main(tmp_path, monkeypatch, tag=tag, version=version)
    assert code == 1
    assert output == ""
    assert tag in capsys.readouterr().err


def test_main_reads_the_tag_from_release_tag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The workflow passes the tag through RELEASE_TAG, not --tag."""
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("RELEASE_TAG", "v0.15.0rc1")
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    assert tool.main(["--package-init", str(_package_init(tmp_path, "0.15.0rc1"))]) == 0
    assert output.read_text().splitlines()[0] == "prerelease=true"


def test_main_refuses_a_dev_tag_given_through_release_tag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("RELEASE_TAG", "v0.15.0.dev0")
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    assert tool.main(["--package-init", str(_package_init(tmp_path, "0.15.0.dev0"))]) == 1
    assert "development version" in capsys.readouterr().err


def test_main_accepts_a_tag_without_github_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A local dry run has no GITHUB_OUTPUT; the answer is printed instead."""
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    package_init = _package_init(tmp_path, "0.15.0")
    assert tool.main(["--tag", "v0.15.0", "--package-init", str(package_init)]) == 0
    assert "a final release" in capsys.readouterr().out


def test_main_without_a_tag_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RELEASE_TAG", raising=False)
    assert tool.main(["--package-init", str(_package_init(tmp_path, "0.15.0"))]) == 1


def test_main_fails_when_the_package_init_has_no_version(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    package_init = tmp_path / "__init__.py"
    package_init.write_text('"""pkg."""\n')
    assert tool.main(["--tag", "v0.15.0", "--package-init", str(package_init)]) == 1
    assert "Could not find __version__" in capsys.readouterr().err


def test_repo_package_version_is_readable() -> None:
    """The regex still finds __version__ in the real file the workflow reads."""
    version = tool.read_package_version(_REPO_ROOT / "src" / "ccs" / "__init__.py")
    from ccs import __version__

    assert version == __version__


# ---------------------------------------------------------------------------
# A support line keeps the stored formats of the release it was cut at
# ---------------------------------------------------------------------------

_SQLITE_FILE = "src/ccs/coordinator/sqlite_registry.py"
_POSTGRES_FILE = "src/ccs/coordinator/postgres/_vocab.py"
_POSTGRES_DDL_FILE = "src/ccs/coordinator/postgres/_ddl_artifacts.py"

#: The SQL a fake store's source holds, as Python source.
_SQLITE_SCHEMA = textwrap.dedent(
    '''\
    _ARTIFACTS_DDL = """
    CREATE TABLE artifacts (
        id      TEXT PRIMARY KEY,
        version INTEGER NOT NULL
    )
    """
    _VERSION_INDEX_DDL = "CREATE INDEX idx_artifacts_version ON artifacts(version)"
    '''
)
_POSTGRES_SCHEMA = '_DDL = """CREATE TABLE {sch}.artifacts (tenant_id text NOT NULL, id text NOT NULL);"""\n'


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull},
    ).stdout.strip()


def _write_formats(
    root: Path,
    *,
    sqlite: int,
    postgres: int | None,
    sqlite_schema: str = _SQLITE_SCHEMA,
    postgres_schema: str = _POSTGRES_SCHEMA,
) -> None:
    sqlite_file = root / _SQLITE_FILE
    sqlite_file.parent.mkdir(parents=True, exist_ok=True)
    sqlite_file.write_text(
        f'"""store."""\n\nSCHEMA_USER_VERSION = {sqlite}\n"""The stamp."""\n\n{sqlite_schema}'
    )
    postgres_file = root / _POSTGRES_FILE
    postgres_ddl = root / _POSTGRES_DDL_FILE
    if postgres is None:
        postgres_file.unlink(missing_ok=True)
        postgres_ddl.unlink(missing_ok=True)
        return
    postgres_file.parent.mkdir(parents=True, exist_ok=True)
    postgres_file.write_text(f"SCHEMA_VERSION_FUNCTION = 'schema_version'\nSCHEMA_VERSION = {postgres}\n")
    postgres_ddl.write_text(postgres_schema)


def _support_line_repo(
    tmp_path: Path,
    *,
    sqlite: int = 11,
    postgres: int | None = 1,
    tag: str = "v0.17.0",
    postgres_schema: str = _POSTGRES_SCHEMA,
) -> Path:
    """A repository whose ``tag`` carries the given stored-format versions."""
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q")
    _write_formats(root, sqlite=sqlite, postgres=postgres, postgres_schema=postgres_schema)
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "base")
    _git(root, "tag", "-a", tag, "-m", tag)
    return root


def _check_line(root: Path, branch: str = "release/0.17.x") -> int:
    return tool.main(["--support-line", branch, "--repo-root", str(root)])


@pytest.mark.parametrize(
    ("branch", "expected"),
    [("release/0.17.x", "v0.17.0"), ("release/1.2.x", "v1.2.0"), ("release/0.8.x", "v0.8.0")],
)
def test_support_line_base_tag_is_its_first_release(branch: str, expected: str) -> None:
    assert tool.support_line_base_tag(branch) == expected


@pytest.mark.parametrize(
    "branch", ["dev", "main", "release/0.17", "release/0.17.1", "release/v0.17.x", "release/0.17.x/fix"]
)
def test_a_branch_that_names_no_support_line_is_refused(branch: str) -> None:
    with pytest.raises(tool.ReleaseTagError, match="support line"):
        tool.support_line_base_tag(branch)


def test_support_line_with_its_base_formats_passes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _support_line_repo(tmp_path)
    (root / "src" / "ccs" / "fix.py").write_text("FIXED = True\n")
    assert _check_line(root) == 0
    assert "v0.17.0" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("sqlite", "postgres", "moved"),
    [
        (12, 1, "SQLite"),
        (11, 2, "Postgres"),
        # A store the base release had no format for is a new format too.
        (11, None, "Postgres"),
    ],
)
def test_support_line_whose_stored_format_moved_fails(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    sqlite: int,
    postgres: int | None,
    moved: str,
) -> None:
    root = _support_line_repo(tmp_path)
    _write_formats(root, sqlite=sqlite, postgres=postgres)
    assert _check_line(root) == 1
    err = capsys.readouterr().err
    assert moved in err
    assert "v0.17.0" in err


def test_support_line_gaining_a_format_its_base_lacked_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _support_line_repo(tmp_path, postgres=None)
    _write_formats(root, sqlite=11, postgres=1)
    assert _check_line(root) == 1
    moved = [line.strip() for line in capsys.readouterr().err.splitlines() if line.startswith("  ")]
    assert moved == [
        "Postgres schema_version(): None at v0.17.0, 1 on release/0.17.x",
        "Postgres schema: absent at v0.17.0, 3 schema objects on release/0.17.x",
    ]


def test_support_line_whose_base_and_tree_both_lack_a_format_passes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A line cut from a release that had no Postgres store yet (v0.16.0 had
    none) keeps having none; an absent format on both sides is no move."""
    root = _support_line_repo(tmp_path, postgres=None)
    assert _check_line(root) == 0
    assert "keeps every stored format of v0.17.0" in capsys.readouterr().out


def test_support_line_without_its_base_tag_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Cannot tell is a failure: without the base tag nothing was compared."""
    root = _support_line_repo(tmp_path, tag="v0.16.0")
    assert _check_line(root) == 1
    assert "Base tag v0.17.0 is not in this checkout" in capsys.readouterr().err


def test_support_line_check_fails_when_a_version_cannot_be_read(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A renamed constant must fail the check, never read as an absent format."""
    root = _support_line_repo(tmp_path)
    (root / _SQLITE_FILE).write_text("STORE_VERSION = 11\n")
    assert _check_line(root) == 1
    assert "SCHEMA_USER_VERSION" in capsys.readouterr().err


def test_support_line_check_refuses_a_branch_that_names_no_line(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _support_line_repo(tmp_path)
    assert _check_line(root, branch="dev") == 1
    assert "support line" in capsys.readouterr().err


def test_the_checked_versions_are_the_ones_the_stores_stamp() -> None:
    """The check reads source text; pin it to the values the stores use."""
    from ccs.coordinator.postgres._vocab import SCHEMA_VERSION
    from ccs.coordinator.sqlite_registry import SCHEMA_USER_VERSION

    versions = tool.read_stored_format_versions(lambda path: (_REPO_ROOT / path).read_text())
    by_store = {label.split()[0]: value for label, value in versions.items()}
    assert by_store == {"SQLite": SCHEMA_USER_VERSION, "Postgres": SCHEMA_VERSION}


# ---------------------------------------------------------------------------
# The schema objects a store's source creates, drops or changes
# ---------------------------------------------------------------------------


def _objects(source: str) -> set[str]:
    return tool.schema_objects_in_python(textwrap.dedent(source))


def test_schema_objects_are_the_tables_columns_and_indexes_the_sql_creates() -> None:
    objects = _objects(
        '''
        _DDL = """
        CREATE TABLE artifacts (
            id      TEXT PRIMARY KEY,
            version INTEGER NOT NULL DEFAULT 0,
            content,
            PRIMARY KEY (id, version),
            FOREIGN KEY (id) REFERENCES other(id) ON DELETE CASCADE,
            UNIQUE (version),
            CHECK (version >= 0),
            CONSTRAINT bounded CHECK (version < 10)
        ) WITHOUT ROWID;
        CREATE UNIQUE INDEX IF NOT EXISTS idx_artifacts_version ON artifacts(version, id);
        CREATE INDEX ON artifacts (content);
        """
        '''
    )
    assert objects == {
        "table artifacts",
        "column artifacts.id",
        "column artifacts.version",
        "column artifacts.content",
        "index idx_artifacts_version",
    }


def test_create_keywords_without_a_name_add_nothing() -> None:
    """The SQLite store turns a fresh-create statement into a migration's
    with ``.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)``: the
    bare keywords, whole or cut short, must not read as a table called IF."""
    assert (
        _objects(
            """
            sql = DDL.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
            idx = IDX.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1)
            cut = "CREATE TABLE IF " + rest
            cut_index = "CREATE UNIQUE INDEX IF " + rest
            """
        )
        == set()
    )


def test_alter_table_add_column_adds_the_column_and_nothing_else() -> None:
    objects = _objects(
        """
        c.execute(
            "ALTER TABLE artifacts ADD COLUMN owner_generation "
            "INTEGER NOT NULL DEFAULT 0"
        )
        c.execute("ALTER TABLE agent_states ADD read_generation INTEGER")
        c.execute(
            "ALTER TABLE IF EXISTS ONLY t ADD COLUMN IF NOT EXISTS a int, "
            "ADD COLUMN b numeric(3, 1), ADD CONSTRAINT c CHECK (a > 0)"
        )
        c.execute("ALTER TABLE t ENABLE ROW LEVEL SECURITY")
        """
    )
    assert objects == {
        "column artifacts.owner_generation",
        "column agent_states.read_generation",
        "column t.a",
        "column t.b",
    }


def test_routines_triggers_views_types_and_sequences_are_read() -> None:
    """The Postgres binding writes only through the store's functions, and
    Postgres knows a function by its parameter list: a function is read with
    its parameters and what it returns, as written. Its body is not read."""
    objects = _objects(
        '''
        F = """
        CREATE OR REPLACE FUNCTION {sch}.record_heartbeat(
            p_tenant_id text,
            p_tick bigint DEFAULT 0,
            OUT outcome text
        )
        RETURNS record
        LANGUAGE plpgsql
        AS $ccs$ BEGIN outcome := 'win'; END $ccs$;
        """
        V = "CREATE FUNCTION {version_sig}\\nRETURNS integer LANGUAGE sql IMMUTABLE AS $ccs$ SELECT 2 $ccs$"
        R = "CREATE FUNCTION s.rows_of(text) RETURNS SETOF text[] STABLE AS $$ SELECT 1 $$"
        T = "CREATE FUNCTION s.pairs() RETURNS TABLE (a text, b bigint) AS $$ SELECT 1 $$"
        P = "CREATE PROCEDURE s.tidy() LANGUAGE sql AS $$ SELECT 1 $$"
        G = (
            "CREATE OR REPLACE CONSTRAINT TRIGGER audit_after AFTER INSERT OR UPDATE OF a, b "
            "ON t FOR EACH ROW EXECUTE FUNCTION f()"
        )
        H = "CREATE TRIGGER IF NOT EXISTS lite_trigger AFTER INSERT ON t BEGIN SELECT 1; END"
        W = "CREATE OR REPLACE TEMP VIEW recent AS SELECT 1; CREATE MATERIALIZED VIEW IF NOT EXISTS totals AS SELECT 1"
        Y = "CREATE TYPE {sch}.outcome AS ENUM ('win', 'lose'); CREATE SEQUENCE IF NOT EXISTS ids"
        '''
    )
    assert objects == {
        "function record_heartbeat(p_tenant_id text, p_tick bigint default 0, out outcome text) returns record",
        "function {version_sig} returns integer",
        "function rows_of(text) returns setof text []",
        "function pairs() returns table (a text, b bigint)",
        "procedure tidy()",
        "trigger audit_after",
        "trigger lite_trigger",
        "view recent",
        "view totals",
        "type outcome",
        "sequence ids",
    }


def test_drops_renames_and_column_changes_are_read() -> None:
    """A migration that drops or renames leaves the CREATE it undoes in the
    source, so the statement itself is an object of the schema."""
    objects = _objects(
        """
        A = "DROP TABLE IF EXISTS old_a, {sch}.old_b CASCADE"
        B = "DROP INDEX CONCURRENTLY IF EXISTS idx_old"
        C = "DROP FUNCTION IF EXISTS {sch}.legacy(text, bigint); DROP TRIGGER audit_after ON t"
        D = "DROP MATERIALIZED VIEW totals"
        E = "ALTER TABLE t RENAME COLUMN a TO b; ALTER TABLE t RENAME c TO d; ALTER TABLE t RENAME TO u"
        F = "ALTER TABLE t DROP COLUMN IF EXISTS e, ALTER COLUMN f TYPE bigint, DROP CONSTRAINT g"
        G = "ALTER TABLE t RENAME CONSTRAINT h TO i; ALTER TABLE t ALTER CONSTRAINT j DEFERRABLE"
        """
    )
    assert objects == {
        "drop table old_a",
        "drop table old_b",
        "drop index idx_old",
        "drop function legacy(text, bigint)",
        "drop trigger audit_after",
        "drop view totals",
        "rename column t.a to b",
        "rename column t.c to d",
        "rename table t to u",
        "drop column t.e",
        "alter column t.f",
    }


def test_quoted_qualified_and_templated_names_read_as_their_last_part() -> None:
    objects = _objects(
        '''
        A = """CREATE TABLE {sch}.heartbeats (tenant_id text NOT NULL, "Last Tick" bigint)"""
        B = 'CREATE TABLE "s"."Mixed" (`a` int, [b] int)'
        C = f"CREATE INDEX {index_name} ON {self.schema}.heartbeats (tenant_id)"
        D = f"CREATE TABLE audit_{suffix} (a int)"
        '''
    )
    assert objects == {
        "table heartbeats",
        "column heartbeats.tenant_id",
        "column heartbeats.last tick",
        "table mixed",
        "column mixed.a",
        "column mixed.b",
        "index {index_name}",
        # Read whole, never piece by piece: no table called audit_.
        "table audit_{suffix}",
        "column audit_{suffix}.a",
    }


def test_documentation_sql_comments_and_sql_strings_are_not_read_as_schema() -> None:
    """Prose describes old and planned tables, and a SQL string literal is
    data; only SQL the code holds as statements counts."""
    objects = _objects(
        '''
        """The v1 schema:

        CREATE TABLE artifacts (id TEXT);
        """
        # CREATE TABLE commented_out (id TEXT)


        def migrate():
            """Run ALTER TABLE agent_states ADD COLUMN deadline_tick."""


        SCHEMA_USER_VERSION = 11
        """Moved when CREATE TABLE extra (id TEXT) landed."""

        DDL = """
        -- CREATE TABLE in_a_comment (id TEXT)
        /* CREATE INDEX idx_in_a_comment ON t(a) */
        CREATE TABLE kept (id TEXT)
        """
        NOTE = "INSERT INTO notes VALUES ('it''s CREATE TABLE ghost (a int)', 'DROP TABLE kept')"
        '''
    )
    assert objects == {"table kept", "column kept.id"}


def _live_sqlite_schema(db: Path) -> set[str]:
    import sqlite3
    from contextlib import closing

    live: set[str] = set()
    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute("SELECT type, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")
        for kind, name in rows.fetchall():
            live.add(f"{kind} {name.lower()}")
            if kind == "table":
                columns = conn.execute(f'PRAGMA table_info("{name}")').fetchall()
                live |= {f"column {name.lower()}.{column[1].lower()}" for column in columns}
    return live


def test_the_sqlite_schema_read_from_source_is_the_schema_a_new_store_has(tmp_path: Path) -> None:
    """Pin the reading to the real store: every table, column and index a
    newly opened SQLite store holds, and nothing it does not."""
    from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry

    SqliteArtifactRegistry(tmp_path / "state.db").close()
    schemas = tool.read_store_schemas(tool.tree_files(_REPO_ROOT))
    assert schemas["SQLite store schema"] == _live_sqlite_schema(tmp_path / "state.db")


def test_the_postgres_schema_read_from_source_is_the_one_provisioning_creates() -> None:
    """The provisioning script names the one-writer index and some functions
    from constants, so the source holds a placeholder (``{fn_name}``) where
    the script holds a name: those are compared with the name left out. The
    one drop in the source is an upgrade's, of a function an earlier version
    had, so the script has none to compare it with."""
    from ccs.coordinator.postgres import provisioning

    script = provisioning.render_provisioning_sql("ccs_check", provisioning._PROVISIONING_ROLE)
    provisioned = tool.schema_objects_in_sql(script)
    from_source = tool.read_store_schemas(tool.tree_files(_REPO_ROOT))["Postgres schema"]
    assert from_source is not None
    upgrade_drops = {o for o in from_source if o.startswith("drop ")}
    assert upgrade_drops == {"drop function {signature}"}
    from_source -= upgrade_drops
    templated = {o for o in from_source if re.match(r"\w+ \{\w+\}", o)}
    assert {o.split()[0] for o in from_source} >= {"table", "column", "index", "function"}

    def unnamed(objects: set[str]) -> Counter[str]:
        # ``{version_sig}`` stands for ``schema_version()``, parentheses and all.
        return Counter(re.sub(r"^(\w+) [^\s(]+(\(\))?", r"\1", o) for o in objects)

    assert from_source - templated <= provisioned
    assert unnamed(provisioned - (from_source - templated)) == unnamed(templated)


@pytest.mark.parametrize(
    ("line_schema", "moved"),
    [
        pytest.param(
            _SQLITE_SCHEMA + '_MIGRATE = "ALTER TABLE artifacts ADD COLUMN owner_generation INTEGER"\n',
            ["SQLite store schema: column artifacts.owner_generation absent at v0.17.0, present on release/0.17.x"],
            id="column-added",
        ),
        pytest.param(
            _SQLITE_SCHEMA + '_COUNTERS = "CREATE TABLE IF NOT EXISTS conflict_counters (artifact_id TEXT)"\n',
            [
                "SQLite store schema: column conflict_counters.artifact_id absent at v0.17.0, "
                "present on release/0.17.x",
                "SQLite store schema: table conflict_counters absent at v0.17.0, present on release/0.17.x",
            ],
            id="table-added",
        ),
        pytest.param(
            _SQLITE_SCHEMA.split("_VERSION_INDEX_DDL")[0],
            ["SQLite store schema: index idx_artifacts_version present at v0.17.0, absent on release/0.17.x"],
            id="index-removed",
        ),
    ],
)
def test_support_line_whose_schema_moved_fails_with_one_line_per_object(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], line_schema: str, moved: list[str]
) -> None:
    """The format constants miss a schema change made without a version
    bump, as 0.9.1 (two columns) and 0.14.1 (a table) shipped; the schema
    read from the source does not."""
    root = _support_line_repo(tmp_path)
    _write_formats(root, sqlite=11, postgres=1, sqlite_schema=line_schema)
    assert _check_line(root) == 1
    err = capsys.readouterr().err
    assert [line.strip() for line in err.splitlines() if line.startswith("  ")] == moved


_POSTGRES_FUNCTION = (
    _POSTGRES_SCHEMA
    + '_FN = """CREATE FUNCTION {sch}.touch(p_id text, p_tick bigint) RETURNS bigint AS $ccs$ SELECT 1 $ccs$"""\n'
)


@pytest.mark.parametrize(
    ("line_schema", "moved"),
    [
        pytest.param(
            _POSTGRES_FUNCTION.replace("p_tick bigint", "p_tick integer"),
            [
                "Postgres schema: function touch(p_id text, p_tick integer) returns bigint absent at v0.17.0, "
                "present on release/0.17.x",
                "Postgres schema: function touch(p_id text, p_tick bigint) returns bigint present at v0.17.0, "
                "absent on release/0.17.x",
            ],
            id="parameter-type-changed",
        ),
        pytest.param(
            _POSTGRES_FUNCTION.replace("RETURNS bigint", "RETURNS text"),
            [
                "Postgres schema: function touch(p_id text, p_tick bigint) returns text absent at v0.17.0, "
                "present on release/0.17.x",
                "Postgres schema: function touch(p_id text, p_tick bigint) returns bigint present at v0.17.0, "
                "absent on release/0.17.x",
            ],
            id="return-type-changed",
        ),
        pytest.param(
            _POSTGRES_FUNCTION + '_TR = "CREATE TRIGGER touched AFTER UPDATE ON {sch}.artifacts EXECUTE FUNCTION f()"\n',
            ["Postgres schema: trigger touched absent at v0.17.0, present on release/0.17.x"],
            id="trigger-added",
        ),
        pytest.param(
            _POSTGRES_FUNCTION + '_MV = "ALTER TABLE {sch}.artifacts RENAME COLUMN id TO artifact_id"\n',
            ["Postgres schema: rename column artifacts.id to artifact_id absent at v0.17.0, present on release/0.17.x"],
            id="column-renamed",
        ),
    ],
)
def test_support_line_whose_postgres_routines_moved_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], line_schema: str, moved: list[str]
) -> None:
    """Postgres keeps a function's old definition until the store is
    upgraded, so a line that changes one needs an upgrade: a migration."""
    root = _support_line_repo(tmp_path, postgres_schema=_POSTGRES_FUNCTION)
    _write_formats(root, sqlite=11, postgres=1, postgres_schema=line_schema)
    assert _check_line(root) == 1
    err = capsys.readouterr().err
    assert [line.strip() for line in err.splitlines() if line.startswith("  ")] == moved


def test_support_line_whose_schema_text_changed_but_not_its_objects_passes(tmp_path: Path) -> None:
    root = _support_line_repo(tmp_path)
    reworded = textwrap.dedent(
        '''\
        # The artifacts table, written as a migration would.
        _ARTIFACTS_DDL = """
        -- every artifact the store knows
        create table if not exists "artifacts" (id TEXT PRIMARY KEY, version INTEGER NOT NULL)
        """
        _VERSION_INDEX_DDL = (
            "CREATE INDEX IF NOT EXISTS idx_artifacts_version "
            "ON artifacts(version)"
        )
        '''
    )
    _write_formats(root, sqlite=11, postgres=1, sqlite_schema=reworded)
    assert _check_line(root) == 0


@pytest.mark.parametrize(
    ("line_schema", "message"),
    [
        pytest.param("", "no CREATE TABLE", id="no-table"),
        pytest.param("def broken(:\n", "Could not parse src/ccs/coordinator/sqlite_registry.py", id="unparseable"),
    ],
)
def test_support_line_check_fails_when_a_schema_cannot_be_read(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], line_schema: str, message: str
) -> None:
    """A store source the check reads no table from is one it cannot see:
    the schema moved out of the files it reads, or the reading broke."""
    root = _support_line_repo(tmp_path)
    _write_formats(root, sqlite=11, postgres=1, sqlite_schema=line_schema)
    assert _check_line(root) == 1
    assert message in capsys.readouterr().err


# ---------------------------------------------------------------------------
# A patch release keeps the stored formats of its line's first release
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("tag", "base"),
    [
        ("v0.17.1", "v0.17.0"),
        ("v0.17.12", "v0.17.0"),
        ("v0.8.4.1", "v0.8.0"),
        ("v0.17.1rc1", "v0.17.0"),
        ("v1.2.3.post1", "v1.2.0"),
        # A hotfix of a line's first release, as v0.8.4.1 was of v0.8.4.
        ("v0.17.0.1", "v0.17.0"),
        ("v0.17.0.1rc1", "v0.17.0"),
        ("v0.17.0.post1", "v0.17.0"),
        ("v0.17.0", None),
        ("v0.17.0rc1", None),
        # A post release of a pre-release still sorts below v0.17.0.
        ("v0.17.0rc1.post1", None),
        ("v1.0.0", None),
    ],
)
def test_release_base_tag_is_the_line_s_first_release_for_a_patch(tag: str, base: str | None) -> None:
    assert tool.release_base_tag(tag) == base


def _commit_tag(root: Path, tag: str) -> str:
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "--allow-empty", "-m", tag)
    _git(root, "tag", "-a", tag, "-m", tag)
    return _git(root, "rev-parse", "HEAD")


def _release_origin(tmp_path: Path, tag: str = "v0.17.1", **line_formats: object) -> Path:
    """A remote whose ``v0.17.0`` carries the default formats and whose
    ``tag`` carries ``line_formats`` (default: the same)."""
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _write_formats(origin, sqlite=11, postgres=1)
    _commit_tag(origin, "v0.17.0")
    _write_formats(origin, **{"sqlite": 11, "postgres": 1, **line_formats})  # type: ignore[arg-type]
    _commit_tag(origin, tag)
    return origin


def _tag_checkout(tmp_path: Path, origin: Path | None, tag: str) -> Path:
    """Check ``tag`` out as actions/checkout does on a tag push: depth 1,
    with that tag and no other. ``origin`` None leaves no remote behind."""
    work = tmp_path / "work"
    work.mkdir()
    _git(work, "init", "-q")
    source = origin if origin is not None else tmp_path / "origin"
    _git(work, "remote", "add", "origin", source.as_uri())
    _git(work, "fetch", "-q", "--no-tags", "--depth=1", "origin", f"+refs/tags/{tag}:refs/tags/{tag}")
    _git(work, "checkout", "-q", "--detach", f"refs/tags/{tag}")
    if origin is None:
        _git(work, "remote", "remove", "origin")
    return work


def _release_main(tmp_path: Path, work: Path, tag: str, *flags: str) -> int:
    package_init = _package_init(tmp_path, tag[1:])
    return tool.main(
        ["--tag", tag, "--package-init", str(package_init), "--no-latest", "--repo-root", str(work), *flags]
    )


def _has_tag(root: Path, tag: str) -> bool:
    return bool(_git(root, "tag", "-l", tag))


@pytest.mark.parametrize("tag", ["v0.17.1", "v0.17.1rc1"])
def test_patch_release_with_its_line_s_formats_passes_and_fetches_the_base_tag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tag: str
) -> None:
    """The build job's checkout holds only the tag that runs; the check
    fetches the line's first release itself."""
    origin = _release_origin(tmp_path, tag)
    work = _tag_checkout(tmp_path, origin, tag)
    assert not _has_tag(work, "v0.17.0")
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    assert _release_main(tmp_path, work, tag, "--check-stored-formats") == 0
    assert _has_tag(work, "v0.17.0")
    assert f"{tag} keeps every stored format of v0.17.0" in capsys.readouterr().out
    assert output.read_text().startswith("prerelease=")


@pytest.mark.parametrize(
    ("line_formats", "moved"),
    [
        ({"sqlite": 12}, "SQLite store user_version: 11 at v0.17.0, 12 on v0.17.1"),
        ({"postgres": 2}, "Postgres schema_version(): 1 at v0.17.0, 2 on v0.17.1"),
        (
            {"sqlite_schema": _SQLITE_SCHEMA + '_M = "ALTER TABLE artifacts ADD COLUMN owner_generation INTEGER"\n'},
            "SQLite store schema: column artifacts.owner_generation absent at v0.17.0, present on v0.17.1",
        ),
    ],
)
def test_patch_release_that_moves_a_stored_format_is_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    line_formats: dict[str, object],
    moved: str,
) -> None:
    """0.9.3 moved the SQLite store from 1 to 2 as a patch release; that now
    ships as a minor release instead."""
    work = _tag_checkout(tmp_path, _release_origin(tmp_path, **line_formats), "v0.17.1")
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    assert _release_main(tmp_path, work, "v0.17.1", "--check-stored-formats") == 1
    err = capsys.readouterr().err
    assert f"  {moved}" in err.splitlines()
    assert "minor release" in err
    assert output.read_text() == ""


@pytest.mark.parametrize("tag", ["v0.17.0.1", "v0.17.0.post1"])
def test_hotfix_of_a_line_s_first_release_that_moves_a_stored_format_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], tag: str
) -> None:
    """A fourth release number or a post release on vX.Y.0 is a patch of
    it, not the line's first release, so it keeps vX.Y.0's formats too."""
    work = _tag_checkout(tmp_path, _release_origin(tmp_path, tag, sqlite=12), tag)
    assert _release_main(tmp_path, work, tag, "--check-stored-formats") == 1
    captured = capsys.readouterr()
    assert f"  SQLite store user_version: 11 at v0.17.0, 12 on {tag}" in captured.err.splitlines()
    assert "first release of its line" not in captured.out


@pytest.mark.parametrize("tag", ["v0.18.0", "v0.18.0rc1"])
def test_first_release_of_a_line_compares_nothing_and_fetches_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], tag: str
) -> None:
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _write_formats(origin, sqlite=12, postgres=2)
    _commit_tag(origin, tag)
    # No remote left: a fetch would fail the check.
    work = _tag_checkout(tmp_path, None, tag)
    assert _release_main(tmp_path, work, tag, "--check-stored-formats") == 0
    assert "first release of its line" in capsys.readouterr().out


@pytest.mark.parametrize("remote", ["base-tag-missing", "no-remote"])
def test_patch_release_whose_base_tag_cannot_be_fetched_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], remote: str
) -> None:
    """Cannot tell is a refusal, and it names the tag it could not read."""
    origin = _release_origin(tmp_path)
    if remote == "base-tag-missing":
        _git(origin, "tag", "-d", "v0.17.0")
        work = _tag_checkout(tmp_path, origin, "v0.17.1")
    else:
        work = _tag_checkout(tmp_path, None, "v0.17.1")
    assert _release_main(tmp_path, work, "v0.17.1", "--check-stored-formats") == 1
    assert "Base tag v0.17.0 is not in this checkout and could not be fetched" in capsys.readouterr().err
    assert not _has_tag(work, "v0.17.0")


def test_base_tag_fetch_leaves_a_full_clone_full(tmp_path: Path) -> None:
    """A depth-limited fetch would make a full local clone shallow; it is
    used only where the checkout already is."""
    origin = _release_origin(tmp_path)
    work = tmp_path / "work"
    subprocess.run(
        ["git", "clone", "-q", "--no-tags", origin.as_uri(), str(work)],
        check=True,
        capture_output=True,
        env={**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull},
    )
    assert _release_main(tmp_path, work, "v0.17.1", "--check-stored-formats") == 0
    assert _has_tag(work, "v0.17.0")
    assert _git(work, "rev-parse", "--is-shallow-repository") == "false"


# ---------------------------------------------------------------------------
# A release tag is on main or on its own release/X.Y.x line
# ---------------------------------------------------------------------------

_GH_COMPARE_STUB = textwrap.dedent(
    """\
    #!/usr/bin/env bash
    # gh api repos/R/compare/BASE...HEAD --jq .status
    echo "$*" >> "$AC_STUB_GH_LOG"
    basehead="${2#*/compare/}"
    base="${basehead%%...*}"
    answer=""
    for pair in $AC_STUB_COMPARE; do
      case "$pair" in "$base="*) answer="${pair#*=}" ;; esac
    done
    case "$answer" in
      404) echo "gh: Not Found (HTTP 404)" >&2; exit 1 ;;
      ""|fail) echo "gh: Server Error (HTTP 502)" >&2; exit 1 ;;
      blank) exit 0 ;;
      *) printf '%s\\n' "$answer" ;;
    esac
    """
)

# Each branch is named by its full ref, so a tag of the same name cannot
# stand in for it.
_MAIN = "refs%2Fheads%2Fmain"
_LINE = "refs%2Fheads%2Frelease%2F0.17.x"
_needs_bash_for_gh = pytest.mark.skipif(shutil.which("bash") is None, reason="the gh stub is a bash script")


def _stub_gh_compare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, answers: dict[str, str]) -> Path:
    stub_bin = tmp_path / "bin"
    stub_bin.mkdir()
    (stub_bin / "gh").write_text(_GH_COMPARE_STUB)
    (stub_bin / "gh").chmod(0o755)
    gh_log = tmp_path / "gh.log"
    gh_log.touch()
    monkeypatch.setenv("PATH", f"{stub_bin}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("AC_STUB_GH_LOG", str(gh_log))
    monkeypatch.setenv("AC_STUB_COMPARE", " ".join(f"{base}={answer}" for base, answer in answers.items()))
    return gh_log


def _tagged_repo(tmp_path: Path, tag: str = "v0.17.1") -> tuple[Path, str]:
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    return root, _commit_tag(root, tag)


def _ancestry_main(tmp_path: Path, root: Path, tag: str = "v0.17.1", *extra: str) -> int:
    return _release_main(tmp_path, root, tag, "--check-ancestry", "--repo", "example/agent-coherence", *extra)


def _compare_call(base: str, sha: str) -> str:
    return f"api repos/example/agent-coherence/compare/{base}...{sha} --jq .status"


@_needs_bash_for_gh
@pytest.mark.parametrize("status", ["behind", "identical"])
def test_tag_on_main_passes_after_one_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], status: str
) -> None:
    root, sha = _tagged_repo(tmp_path)
    gh_log = _stub_gh_compare(tmp_path, monkeypatch, {_MAIN: status})
    assert _ancestry_main(tmp_path, root) == 0
    assert gh_log.read_text().splitlines() == [_compare_call(_MAIN, sha)]
    assert "is on main" in capsys.readouterr().out


@_needs_bash_for_gh
@pytest.mark.parametrize("main_status", ["ahead", "diverged"])
@pytest.mark.parametrize("line_status", ["behind", "identical"])
def test_tag_on_its_own_release_line_passes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    main_status: str,
    line_status: str,
) -> None:
    root, sha = _tagged_repo(tmp_path)
    gh_log = _stub_gh_compare(tmp_path, monkeypatch, {_MAIN: main_status, _LINE: line_status})
    assert _ancestry_main(tmp_path, root) == 0
    assert gh_log.read_text().splitlines() == [_compare_call(_MAIN, sha), _compare_call(_LINE, sha)]
    assert "is on release/0.17.x" in capsys.readouterr().out


@_needs_bash_for_gh
@pytest.mark.parametrize(
    "answers",
    [
        pytest.param({_MAIN: "ahead", _LINE: "404"}, id="no-such-line"),
        pytest.param({_MAIN: "diverged", _LINE: "ahead"}, id="ahead-of-the-line"),
        pytest.param({_MAIN: "ahead", _LINE: "diverged"}, id="off-the-line"),
    ],
)
def test_tag_on_neither_main_nor_its_line_is_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    answers: dict[str, str],
) -> None:
    root, sha = _tagged_repo(tmp_path)
    _stub_gh_compare(tmp_path, monkeypatch, answers)
    output = tmp_path / "github_output"
    output.touch()
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    assert _ancestry_main(tmp_path, root) == 1
    err = capsys.readouterr().err
    assert "on neither main nor release/0.17.x" in err
    assert sha[:12] in err
    assert output.read_text() == ""


@_needs_bash_for_gh
@pytest.mark.parametrize(
    "answers",
    [
        # A tag named like a branch would answer for its bare name; only the
        # branch's full ref is asked.
        pytest.param(
            {"main": "identical", _MAIN: "ahead", _LINE: "404"},
            id="tag-named-main",
        ),
        pytest.param(
            {_MAIN: "ahead", "release%2F0.17.x": "identical", _LINE: "404"},
            id="tag-named-like-the-line",
        ),
    ],
)
def test_a_tag_named_like_a_branch_does_not_stand_in_for_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    answers: dict[str, str],
) -> None:
    root, sha = _tagged_repo(tmp_path)
    gh_log = _stub_gh_compare(tmp_path, monkeypatch, answers)
    assert _ancestry_main(tmp_path, root) == 1
    assert "on neither main nor release/0.17.x" in capsys.readouterr().err
    assert gh_log.read_text().splitlines() == [_compare_call(_MAIN, sha), _compare_call(_LINE, sha)]


@_needs_bash_for_gh
@pytest.mark.parametrize(
    "answers",
    [
        pytest.param({_MAIN: "fail"}, id="main-lookup-fails"),
        pytest.param({_MAIN: "404"}, id="main-not-found"),
        # A 404 for main is GitHub not knowing main or the commit: a line's
        # answer is not trusted after it.
        pytest.param({_MAIN: "404", _LINE: "behind"}, id="main-not-found-line-behind"),
        pytest.param({_MAIN: "blank"}, id="main-answers-nothing"),
        pytest.param({_MAIN: "null"}, id="main-answers-no-status"),
        pytest.param({_MAIN: "ahead", _LINE: "fail"}, id="line-lookup-fails"),
        pytest.param({_MAIN: "ahead", _LINE: "blank"}, id="line-answers-nothing"),
        pytest.param({_MAIN: "ahead", _LINE: "unexpected"}, id="line-answers-unknown-status"),
    ],
)
def test_ancestry_that_cannot_be_read_is_refused_as_could_not_tell(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    answers: dict[str, str],
) -> None:
    root, _sha = _tagged_repo(tmp_path)
    _stub_gh_compare(tmp_path, monkeypatch, answers)
    assert _ancestry_main(tmp_path, root) == 1
    assert "Could not tell" in capsys.readouterr().err


def test_ancestry_without_gh_is_refused_as_could_not_tell(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root, _sha = _tagged_repo(tmp_path)
    monkeypatch.setattr(tool.shutil, "which", lambda _name: None)
    assert _ancestry_main(tmp_path, root) == 1
    assert "Could not tell" in capsys.readouterr().err


def test_ancestry_without_a_repository_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root, _sha = _tagged_repo(tmp_path)
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    monkeypatch.setattr(tool, "fetch_compare_status", _no_lookup)
    assert _release_main(tmp_path, root, "v0.17.1", "--check-ancestry") == 1
    assert "No repository" in capsys.readouterr().err


def test_ancestry_of_a_tag_missing_from_the_checkout_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root, _sha = _tagged_repo(tmp_path, "v0.17.0")
    monkeypatch.setattr(tool, "fetch_compare_status", _no_lookup)
    assert _ancestry_main(tmp_path, root) == 1
    assert "v0.17.1 is not in this checkout" in capsys.readouterr().err


@_needs_bash_for_gh
def test_both_release_checks_pass_together(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _tag_checkout(tmp_path, _release_origin(tmp_path), "v0.17.1")
    _stub_gh_compare(tmp_path, monkeypatch, {_MAIN: "behind"})
    assert _ancestry_main(tmp_path, work, "v0.17.1", "--check-stored-formats") == 0


# ---------------------------------------------------------------------------
# release.yml wiring
# ---------------------------------------------------------------------------


def _jobs(workflow: Path) -> dict:
    return yaml.safe_load(workflow.read_text())["jobs"]


def _needs(job: dict) -> set[str]:
    needs = job.get("needs") or []
    return {needs} if isinstance(needs, str) else set(needs)


def _step(job: dict, *, step_id: str | None = None, uses: str | None = None) -> dict:
    for step in job.get("steps") or []:
        if step_id is not None and step.get("id") == step_id:
            return step
        if uses is not None and str(step.get("uses", "")).startswith(uses):
            return step
    raise AssertionError(f"no step with id={step_id!r} uses={uses!r}")


# A wheel only: building `packaging` from its sdist would install a build
# backend that no hash pins.
_PINNED_PACKAGING_INSTALL = [
    "python", "-m", "pip", "install",
    "--only-binary", ":all:",
    "--require-hashes",
    "-r", ".github/requirements/release-tag.txt",
]


def _installs_packaging_then_runs_the_check(step: dict) -> str:
    run = step["run"]
    lines = [line.strip() for line in run.splitlines() if line.strip()]
    # A fresh setup-python interpreter has no `packaging`; without the
    # install the check dies on its import instead of judging the tag. The
    # install comes only from the hash-pinned file, so the version that runs
    # does not move with what PyPI serves on release day.
    (install,) = [shlex.split(line) for line in lines if " pip " in f" {line} "]
    assert install == _PINNED_PACKAGING_INSTALL
    check_at = next(i for i, line in enumerate(lines) if line.startswith("python tools/check_release_tag.py"))
    assert lines.index(shlex.join(install)) < check_at
    assert step["env"]["RELEASE_TAG"] == "${{ github.ref_name }}"
    return run


_TOKEN_REFERENCES = ("GH_TOKEN", "GITHUB_TOKEN", "github.token", "secrets.")


def _holds_a_token(block: dict | None) -> bool:
    return any(ref in str((block or {}).get("env") or "") for ref in _TOKEN_REFERENCES)


def _pip_installs(step: dict) -> list[str]:
    return [
        line.strip()
        for line in str(step.get("run", "")).splitlines()
        if " pip " in f" {line} " and " install " in f" {line} "
    ]


def test_no_release_step_installs_a_package_by_name_alone_with_a_token() -> None:
    """Nothing PyPI may serve at any version is installed in a job before or
    in its last step that holds a token: an installed package stays on the
    job's interpreter, so it runs in every later step, the token's included.
    A token set for the whole workflow or job counts for every step."""
    workflow = yaml.safe_load(_RELEASE_WORKFLOW.read_text())
    unpinned = []
    for job_name, job in workflow["jobs"].items():
        steps = job.get("steps") or []
        whole_job = _holds_a_token(workflow) or _holds_a_token(job)
        holders = [i for i, step in enumerate(steps) if whole_job or _holds_a_token(step)]
        if not holders:
            continue
        unpinned += [
            f"{job_name}: {step.get('name') or step.get('id')}: {line}"
            for step in steps[: holders[-1] + 1]
            for line in _pip_installs(step)
            if "--require-hashes" not in line
        ]
    assert not unpinned, f"unpinned installs up to a step that holds a token: {unpinned}"


def test_release_workflow_restores_no_pip_cache() -> None:
    """pip trusts a wheel from its cache that records one of the expected
    hashes without hashing it again, and setup-python's pip cache is shared
    with CI runs on main, so a restored cache could stand in for a pinned
    install."""
    cached = [
        job_name
        for job_name, job in _jobs(_RELEASE_WORKFLOW).items()
        for step in job.get("steps") or []
        if str(step.get("uses", "")).startswith("actions/setup-python@") and (step.get("with") or {}).get("cache")
    ]
    assert not cached, f"jobs that restore a pip cache: {cached}"


def test_release_build_job_gates_the_tag_and_leaves_latest_to_the_release_job() -> None:
    build = _jobs(_RELEASE_WORKFLOW)["build"]
    run = _installs_packaging_then_runs_the_check(_step(build, step_id="release-tag"))
    assert "python tools/check_release_tag.py --no-latest" in run
    # A Latest answer read here would be stale by the time the release is
    # created: the PyPI environment can hold the run for hours in between.
    assert "latest" not in (build.get("outputs") or {})


def test_release_build_job_checks_formats_and_ancestry_with_a_token() -> None:
    """A patch release keeps its line's stored formats, and a release tag is
    on main or on its own line, before anything is built. The ancestry
    lookup reads this repository through gh, which needs a token."""
    step = _step(_jobs(_RELEASE_WORKFLOW)["build"], step_id="release-tag")
    check = next(line for line in step["run"].splitlines() if "tools/check_release_tag.py" in line)
    assert check.split() == [
        "python",
        "tools/check_release_tag.py",
        "--no-latest",
        "--check-stored-formats",
        "--check-ancestry",
    ]
    assert step["env"]["GH_TOKEN"] == "${{ github.token }}"


def test_release_tag_check_runs_before_anything_is_built() -> None:
    """The tag check is the build job's first command, so nothing installed
    from PyPI at an unpinned version has run before it."""
    steps = _jobs(_RELEASE_WORKFLOW)["build"]["steps"]
    commands = [s for s in steps if "run" in s]
    assert commands[0].get("id") == "release-tag"
    assert any(s["run"] == "python -m build" for s in commands[1:])


def test_release_marks_are_decided_after_pypi_in_a_read_only_job() -> None:
    """Two tags pushed close together (a new line and an older-line fix) both
    pass the build long before either release exists. Deciding Latest after
    the PyPI publish, right before the release is created and against the
    tags, lets the later decision see the newer line. The decision installs
    and runs Python code, so the job that makes it can only read."""
    jobs = _jobs(_RELEASE_WORKFLOW)
    marks = jobs["release-marks"]
    assert marks["permissions"] == {"contents": "read"}
    assert "publish" in _needs(marks)
    decide = _step(marks, step_id="release-tag")
    run = _installs_packaging_then_runs_the_check(decide)
    assert "--no-latest" not in run
    # The tag lookup reads this repository through gh, which needs a token;
    # GITHUB_REPOSITORY is set on every runner.
    assert decide["env"]["GH_TOKEN"] == "${{ github.token }}"
    assert marks["outputs"] == {
        "prerelease": "${{ steps.release-tag.outputs.prerelease }}",
        "latest": "${{ steps.release-tag.outputs.latest }}",
    }
    steps = marks["steps"]
    checkout = _step(marks, uses="actions/checkout@")
    assert checkout["with"]["persist-credentials"] is False
    assert steps.index(checkout) < steps.index(_step(marks, uses="actions/setup-python@")) < steps.index(decide)


def test_github_release_job_runs_only_pinned_actions() -> None:
    """The job holds contents: write, so no step in it runs a command or
    installs anything: only actions pinned by commit see that token."""
    job = _jobs(_RELEASE_WORKFLOW)["github-release"]
    assert job["permissions"] == {"contents": "write"}
    steps = job["steps"]
    assert [step for step in steps if "run" in step] == []
    assert all(re.fullmatch(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}", step["uses"]) for step in steps)
    downloads = [i for i, s in enumerate(steps) if s["uses"].startswith("actions/download-artifact@")]
    assert downloads
    assert steps.index(_step(job, uses="softprops/action-gh-release@")) == len(steps) - 1 > max(downloads)


def test_github_release_is_marked_prerelease_and_latest_from_the_release_marks_job() -> None:
    """Without make_latest GitHub marks every final release Latest, so a fix
    released on an older support line would displace the newer line."""
    job = _jobs(_RELEASE_WORKFLOW)["github-release"]
    assert "release-marks" in _needs(job)
    release_step = _step(job, uses="softprops/action-gh-release@")
    assert release_step["with"]["prerelease"] == "${{ needs.release-marks.outputs.prerelease }}"
    assert release_step["with"]["make_latest"] == "${{ needs.release-marks.outputs.latest }}"


def test_nothing_publishes_before_the_tag_check_passes() -> None:
    """The tag check runs in build; both publishing jobs wait on it.

    The GitHub release also waits for PyPI, so a failed or rejected PyPI
    publish leaves no GitHub release for the registry workflow to pick up.
    """
    jobs = _jobs(_RELEASE_WORKFLOW)
    assert "build" in _needs(jobs["publish"])
    assert {"build", "publish", "release-marks"} <= _needs(jobs["github-release"])



# ---------------------------------------------------------------------------
# publish-mcp.yml: only the latest final release reaches the MCP Registry
# ---------------------------------------------------------------------------


def _mcp_steps() -> list[dict]:
    return _jobs(_MCP_WORKFLOW)["publish"]["steps"]


def test_every_registry_step_runs_only_when_the_resolve_step_says_publish() -> None:
    steps = _mcp_steps()
    resolve_at = next(i for i, s in enumerate(steps) if s.get("name") == _RESOLVE_STEP)
    assert steps[resolve_at]["id"] == "release"
    later = steps[resolve_at + 1 :]
    assert later, "the resolve step must come before the registry steps"
    for step in later:
        assert step.get("if") == "steps.release.outputs.publish == 'true'", step.get("name")


def test_resolve_step_reads_the_tag_from_the_triggering_event() -> None:
    """The resolve tests below set these variables directly; this pins where they come from."""
    steps = {step.get("name"): step for step in _mcp_steps()}
    env = steps[_RESOLVE_STEP]["env"]
    assert env["EVENT_RELEASE_TAG"] == "${{ github.event.release.tag_name }}"
    assert env["WORKFLOW_RUN_TAG"] == "${{ github.event.workflow_run.head_branch }}"
    sync = steps[_SYNC_STEP]
    assert sync["env"]["RELEASE_TAG"] == "${{ steps.release.outputs.tag }}"


def test_workflow_run_publishes_only_after_a_tag_push_in_this_repository() -> None:
    """The tag comes from the triggering run's head_branch, so that run must be ours."""
    condition = " ".join(_jobs(_MCP_WORKFLOW)["publish"]["if"].split())
    assert condition == (
        "github.event_name != 'workflow_run' || ( "
        "github.event.workflow_run.conclusion == 'success' && "
        "github.event.workflow_run.event == 'push' && "
        "github.event.workflow_run.head_repository.full_name == github.repository )"
    )


_GH_STUB = textwrap.dedent(
    """\
    #!/usr/bin/env bash
    # gh release view [TAG] --repo R --json FIELD -q EXPR
    echo "$*" >> "$AC_STUB_GH_LOG"
    [ "$1" = release ] && [ "$2" = view ] || exit 2
    shift 2
    tag=""
    case "${1:-}" in --*) ;; *) tag="$1"; shift ;; esac
    field=""
    while [ $# -gt 0 ]; do
      case "$1" in --json) field="$2"; shift 2 ;; *) shift ;; esac
    done
    case "$field" in
      tagName)
        if [ -z "$tag" ] && [ -n "${AC_STUB_LATEST_FAIL:-}" ]; then
          echo "release not found" >&2
          exit 1
        fi
        echo "${tag:-$AC_STUB_LATEST}" ;;
      isPrerelease)
        if [ -n "${AC_STUB_GH_FAIL:-}" ]; then
          echo "release not found" >&2
          exit 1
        elif [ -n "${AC_STUB_PRERELEASE_ANSWER:-}" ]; then
          echo "$AC_STUB_PRERELEASE_ANSWER"
        else
          case " $AC_STUB_PRERELEASES " in
            *" $tag "*) echo true ;;
            *) echo false ;;
          esac
        fi ;;
      *) exit 3 ;;
    esac
    """
)


def _step_script(name: str) -> str:
    for step in _mcp_steps():
        if step.get("name") == name:
            return step["run"]
    raise AssertionError(f"no {name!r} step in {_MCP_WORKFLOW}")


def _run_resolve(
    tmp_path: Path,
    *,
    event_release_tag: str = "",
    workflow_run_tag: str = "",
    latest: str | None = None,
    prereleases: tuple[str, ...] = (),
    prerelease_answer: str = "",
    gh_fails: bool = False,
    latest_fails: bool = False,
) -> tuple[subprocess.CompletedProcess[str], dict[str, str], str]:
    """Run the resolve step. GitHub's latest release defaults to the tag that
    ran: what release.yml leaves behind after a release it marked Latest."""
    if latest is None:
        latest = workflow_run_tag or event_release_tag or "v0.14.1"
    stub_bin = tmp_path / "bin"
    stub_bin.mkdir()
    (stub_bin / "gh").write_text(_GH_STUB)
    (stub_bin / "gh").chmod(0o755)
    output = tmp_path / "github_output"
    output.touch()
    gh_log = tmp_path / "gh.log"
    gh_log.touch()
    env = {
        **os.environ,
        "PATH": f"{stub_bin}:{os.environ.get('PATH', '')}",
        "GITHUB_OUTPUT": str(output),
        "GITHUB_REPOSITORY": "example/agent-coherence",
        "GH_TOKEN": "unused",
        # Set explicitly, never inherited from the caller's environment.
        "EVENT_RELEASE_TAG": event_release_tag,
        "WORKFLOW_RUN_TAG": workflow_run_tag,
        "AC_STUB_GH_LOG": str(gh_log),
        "AC_STUB_LATEST": latest,
        "AC_STUB_PRERELEASES": " ".join(prereleases),
        "AC_STUB_PRERELEASE_ANSWER": prerelease_answer,
        **({"AC_STUB_GH_FAIL": "1"} if gh_fails else {}),
        **({"AC_STUB_LATEST_FAIL": "1"} if latest_fails else {}),
    }
    # A `run:` with no `shell:` executes as `bash -e {0}` on the runner: no
    # pipefail, so a failure inside a pipe would not stop the step there
    # either. The fail-closed tests below must not pass on a stricter shell.
    proc = subprocess.run(
        ["bash", "-e", "-c", _step_script(_RESOLVE_STEP)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    outputs = dict(
        line.split("=", 1) for line in output.read_text().splitlines() if "=" in line
    )
    return proc, outputs, gh_log.read_text()


_needs_bash = pytest.mark.skipif(
    shutil.which("bash") is None, reason="the step's script runs under bash, as on the runner"
)

_LATEST_QUERY = "release view --repo example/agent-coherence --json tagName -q .tagName"


@_needs_bash
def test_workflow_run_after_an_rc_skips_the_registry(tmp_path: Path) -> None:
    proc, outputs, _ = _run_resolve(
        tmp_path, workflow_run_tag="v0.15.0rc1", prereleases=("v0.15.0rc1",), latest="v0.14.1"
    )
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": "v0.15.0rc1", "publish": "false"}
    assert "not publishing it to the MCP Registry" in proc.stdout


@_needs_bash
def test_workflow_run_publishes_the_tag_that_ran(tmp_path: Path) -> None:
    """The run's own tag is what gets published; the latest release is only
    compared against it. The latest is never a pre-release, so resolving the
    tag through it would hand the registry the previous final release after
    an rc run."""
    proc, outputs, gh_log = _run_resolve(tmp_path, workflow_run_tag="v0.15.0")
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": "v0.15.0", "publish": "true"}
    assert _LATEST_QUERY in gh_log.splitlines()


@_needs_bash
@pytest.mark.parametrize("entry", ["workflow_run_tag", "event_release_tag"])
def test_release_below_the_latest_skips_the_registry(tmp_path: Path, entry: str) -> None:
    """A fix released on an older support line after a newer line: GitHub
    keeps the newer release as Latest, and the registry keeps its version."""
    proc, outputs, _ = _run_resolve(tmp_path, latest="v0.17.0", **{entry: "v0.16.2"})
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": "v0.16.2", "publish": "false"}
    assert "is not the latest release (v0.17.0)" in proc.stdout


@_needs_bash
def test_failed_latest_lookup_fails_the_job(tmp_path: Path) -> None:
    """Cannot tell whether the tag is the latest: nothing is published."""
    proc, outputs, _ = _run_resolve(tmp_path, workflow_run_tag="v0.15.0", latest_fails=True)
    assert proc.returncode != 0
    assert outputs == {}


@_needs_bash
def test_empty_latest_answer_fails_the_job(tmp_path: Path) -> None:
    proc, outputs, _ = _run_resolve(tmp_path, workflow_run_tag="v0.15.0", latest="")
    assert proc.returncode != 0
    assert outputs == {}
    assert "latest" in proc.stderr


@_needs_bash
def test_release_event_for_a_prerelease_skips_the_registry(tmp_path: Path) -> None:
    proc, outputs, _ = _run_resolve(
        tmp_path, event_release_tag="v0.15.0b1", prereleases=("v0.15.0b1",), latest="v0.14.1"
    )
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": "v0.15.0b1", "publish": "false"}


@_needs_bash
def test_manual_dispatch_publishes_the_latest_release(tmp_path: Path) -> None:
    proc, outputs, gh_log = _run_resolve(tmp_path, latest="v0.14.1")
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": "v0.14.1", "publish": "true"}
    # The stub ignores -q, so the lookup's query is pinned here.
    assert _LATEST_QUERY in gh_log.splitlines()


@_needs_bash
def test_unreadable_prerelease_flag_fails_the_job(tmp_path: Path) -> None:
    """Cannot tell is not 'false': an unknown answer must not publish."""
    proc, outputs, _ = _run_resolve(
        tmp_path, workflow_run_tag="v0.15.0", prerelease_answer="null"
    )
    assert proc.returncode != 0
    assert "publish" not in outputs


@_needs_bash
def test_failed_release_lookup_fails_the_job(tmp_path: Path) -> None:
    proc, outputs, _ = _run_resolve(tmp_path, workflow_run_tag="v0.15.0", gh_fails=True)
    assert proc.returncode != 0
    assert outputs == {}


_ENTRY_POINTS = {
    "workflow_run": "workflow_run_tag",
    "release": "event_release_tag",
    "workflow_dispatch": "latest",
}


@_needs_bash
@pytest.mark.parametrize("entry", sorted(_ENTRY_POINTS))
@pytest.mark.parametrize("tag", ["v0.15.0.dev0", "v0.15.0rc1.dev2", "v0.15.0dev0"])
def test_dev_tag_released_as_final_fails_the_job(tmp_path: Path, tag: str, entry: str) -> None:
    """A commit from before the tag check, or a release made by hand, can
    leave a dev release marked final; its name alone keeps it off the registry,
    however the workflow was started."""
    proc, outputs, _ = _run_resolve(tmp_path, **{_ENTRY_POINTS[entry]: tag})
    assert proc.returncode != 0
    assert outputs == {}
    assert "development version" in proc.stderr


@_needs_bash
@pytest.mark.parametrize("entry", sorted(_ENTRY_POINTS))
def test_final_named_tag_marked_prerelease_skips_the_registry(tmp_path: Path, entry: str) -> None:
    """The name check only ever adds a skip: a release whose name looks final
    but which GitHub marks as a pre-release is still kept off the registry."""
    proc, outputs, gh_log = _run_resolve(
        tmp_path, prereleases=("v0.16.0",), **{_ENTRY_POINTS[entry]: "v0.16.0"}
    )
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": "v0.16.0", "publish": "false"}
    # The stub answers by field and ignores -q, so the query itself is pinned
    # here: a jq expression that always yields a boolean would pass the
    # true/false guard and drop the flag.
    assert (
        "release view v0.16.0 --repo example/agent-coherence --json isPrerelease -q .isPrerelease"
        in gh_log.splitlines()
    )


@_needs_bash
@pytest.mark.parametrize("entry", sorted(_ENTRY_POINTS))
@pytest.mark.parametrize(
    "tag", ["v0.15.0rc1", "v0.15.0a1", "v0.15.0b1", "v0.15.0-rc1", "v0.15.0rc1v1"]
)
def test_prerelease_named_tag_released_as_final_skips_the_registry(
    tmp_path: Path, tag: str, entry: str
) -> None:
    proc, outputs, _ = _run_resolve(tmp_path, **{_ENTRY_POINTS[entry]: tag})
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": tag, "publish": "false"}
    assert "not publishing it to the MCP Registry" in proc.stdout


@_needs_bash
@pytest.mark.parametrize("tag", ["v0.15.0", "v0.8.4.1", "v0.15.0.post1"])
def test_final_named_tag_released_as_final_publishes(tmp_path: Path, tag: str) -> None:
    proc, outputs, _ = _run_resolve(tmp_path, workflow_run_tag=tag)
    assert proc.returncode == 0, proc.stderr
    assert outputs == {"tag": tag, "publish": "true"}


@_needs_bash
@pytest.mark.skipif(shutil.which("jq") is None, reason="the step runs jq, as on the runner")
def test_sync_step_writes_the_tag_version_into_both_server_json_fields(tmp_path: Path) -> None:
    """The registry refuses a version it already holds, so both fields must move."""
    shutil.copy(_REPO_ROOT / "server.json", tmp_path / "server.json")
    proc = subprocess.run(
        ["bash", "-e", "-c", _step_script(_SYNC_STEP)],
        cwd=tmp_path,
        env={**os.environ, "RELEASE_TAG": "v9.8.7"},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    manifest = json.loads((tmp_path / "server.json").read_text())
    assert manifest["version"] == "9.8.7"
    assert manifest["packages"][0]["version"] == "9.8.7"
