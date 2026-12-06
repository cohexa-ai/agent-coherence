# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Check a release tag against the package version, and classify the release.

The release workflow runs this on every ``v*`` tag before it builds or
publishes anything. It fails when the tag does not name the package version,
and when that version is a development release (``.devN``): a dev build is a
snapshot of an unreleased branch, not something to publish. Any other version
passes. A pre-release (``aN``, ``bN``, ``rcN``) is reported as one, so the
workflow can mark the GitHub release as a pre-release. PyPI still receives it,
and pip installs it only when asked (``--pre`` or an exact pin).

It also decides whether the GitHub release is marked Latest: only a final
release at or above the repository's latest GitHub release is. The answer
comes from GitHub, not from the tags in the checkout, which is shallow. When
the latest release cannot be read, the release is not marked Latest. A fix
released on an older support line therefore leaves the newer line as Latest,
and publish-mcp.yml, which publishes only the latest release, leaves the MCP
Registry on the newer line too.

With ``--support-line``, it checks instead that a support-line branch
(``release/X.Y.x``) keeps the stored-format versions of its base release
``vX.Y.0``: the SQLite store's ``user_version`` and the Postgres schema's
``schema_version()``. A support line never takes a store migration, so a
user can move along the line without migrating their store.

Usage:
    RELEASE_TAG=v0.15.0 python tools/check_release_tag.py
    python tools/check_release_tag.py --tag v0.15.0rc1
    python tools/check_release_tag.py --support-line release/0.17.x

When ``GITHUB_OUTPUT`` is set, a successful tag check appends
``prerelease=true|false`` and ``latest=true|false`` to it for later steps and
jobs. The latest lookup runs ``gh`` against ``--repo`` (default:
``$GITHUB_REPOSITORY``); with no repository nothing is looked up.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from packaging.version import InvalidVersion, Version

_REPO_ROOT = Path(__file__).resolve().parents[1]
_PACKAGE_INIT = _REPO_ROOT / "src" / "ccs" / "__init__.py"
_VERSION_LINE = re.compile(r'^__version__\s*=\s*"([^"]+)"', re.MULTILINE)
_SUPPORT_LINE = re.compile(r"^release/(\d+)\.(\d+)\.x$")
_LOOKUP_TIMEOUT_SEC = 60

#: Every stored format a support line pins: (label, file, constant). The
#: constant is read from the file's text, at the base tag and in the tree.
STORED_FORMATS: tuple[tuple[str, str, str], ...] = (
    ("SQLite store user_version", "src/ccs/coordinator/sqlite_registry.py", "SCHEMA_USER_VERSION"),
    ("Postgres schema_version()", "src/ccs/coordinator/postgres/_vocab.py", "SCHEMA_VERSION"),
)


class ReleaseTagError(ValueError):
    """The tag must not be released; the message says why."""


@dataclass(frozen=True)
class ReleaseKind:
    """What the tag releases."""

    version: str
    is_prerelease: bool


def read_package_version(package_init: Path) -> str:
    """Return ``__version__`` as written in ``package_init``."""
    match = _VERSION_LINE.search(package_init.read_text())
    if match is None:
        raise ReleaseTagError(f"Could not find __version__ in {package_init}")
    return match.group(1)


def classify_release(tag: str, version: str) -> ReleaseKind:
    """Return the release ``tag`` makes, or raise ``ReleaseTagError``.

    A dev release is refused before the pre-release question is asked,
    because ``packaging`` counts a dev release as a pre-release too.
    """
    expected_tag = f"v{version}"
    if tag != expected_tag:
        raise ReleaseTagError(
            f"Release tag {tag} does not match package version {version} "
            f"(expected {expected_tag})"
        )
    try:
        parsed = Version(version)
    except InvalidVersion as exc:
        raise ReleaseTagError(f"Package version {version} is not a valid PEP 440 version") from exc
    if parsed.is_devrelease:
        raise ReleaseTagError(
            f"Release tag {tag} names a development version ({version}). "
            "Set the release version in src/ccs/__init__.py before tagging."
        )
    return ReleaseKind(version=version, is_prerelease=parsed.is_prerelease)


def fetch_latest_release_tag(repo: str) -> str | None:
    """The tag of ``repo``'s latest GitHub release, or None when it cannot be read."""
    if shutil.which("gh") is None:
        return None
    try:
        proc = subprocess.run(  # noqa: S603 - fixed argv, repo is passed as one argument
            ["gh", "api", f"repos/{repo}/releases/latest", "--jq", ".tag_name"],
            capture_output=True,
            text=True,
            timeout=_LOOKUP_TIMEOUT_SEC,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    tag = proc.stdout.strip()
    return tag if proc.returncode == 0 and tag else None


def is_latest_release(kind: ReleaseKind, latest_tag: str | None) -> bool:
    """Whether ``kind`` is at or above ``latest_tag``. Unknown is not latest."""
    if kind.is_prerelease or latest_tag is None or not latest_tag.startswith("v"):
        return False
    try:
        latest = Version(latest_tag[1:])
    except InvalidVersion:
        return False
    return Version(kind.version) >= latest


def support_line_base_tag(branch: str) -> str:
    """The release a ``release/X.Y.x`` branch was cut at: ``vX.Y.0``."""
    match = _SUPPORT_LINE.match(branch)
    if match is None:
        raise ReleaseTagError(f"{branch} names no support line (expected release/X.Y.x)")
    return f"v{match.group(1)}.{match.group(2)}.0"


def read_stored_format_versions(read_file: Callable[[str], str | None]) -> dict[str, int | None]:
    """Each stored format's version; None where ``read_file`` finds no file.

    A file that exists without its constant raises: the check must not read
    a renamed constant as a store the release does not have.
    """
    versions: dict[str, int | None] = {}
    for label, path, constant in STORED_FORMATS:
        text = read_file(path)
        if text is None:
            versions[label] = None
            continue
        match = re.search(rf"^{constant}\s*=\s*(\d+)\s*$", text, re.MULTILINE)
        if match is None:
            raise ReleaseTagError(f"Could not find {constant} in {path}")
        versions[label] = int(match.group(1))
    return versions


def _working_tree_reader(root: Path) -> Callable[[str], str | None]:
    def read(path: str) -> str | None:
        file = root / path
        return file.read_text(encoding="utf-8") if file.is_file() else None

    return read


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed git argv
        ["git", "-C", str(root), *args], capture_output=True, text=True, check=False
    )


def _tag_reader(root: Path, tag: str) -> Callable[[str], str | None]:
    if _git(root, "rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}").returncode != 0:
        raise ReleaseTagError(f"Base tag {tag} is not in this checkout; fetch it and run again")

    def read(path: str) -> str | None:
        if _git(root, "cat-file", "-e", f"{tag}:{path}").returncode != 0:
            return None
        shown = _git(root, "show", f"{tag}:{path}")
        if shown.returncode != 0:
            raise ReleaseTagError(f"Could not read {path} at {tag}: {shown.stderr.strip()}")
        return shown.stdout

    return read


def check_support_line(root: Path, branch: str) -> tuple[str, list[str]]:
    """The base tag, and one line per stored format the branch moved."""
    base_tag = support_line_base_tag(branch)
    at_base = read_stored_format_versions(_tag_reader(root, base_tag))
    in_tree = read_stored_format_versions(_working_tree_reader(root))
    moved = [
        f"{label}: {at_base[label]} at {base_tag}, {in_tree[label]} on {branch}"
        for label in at_base
        if at_base[label] != in_tree[label]
    ]
    return base_tag, moved


def _write_step_output(kind: ReleaseKind, *, latest: bool) -> None:
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        return
    with open(output_path, "a", encoding="utf-8") as output:
        output.write(f"prerelease={'true' if kind.is_prerelease else 'false'}\n")
        output.write(f"latest={'true' if latest else 'false'}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--tag",
        default=os.environ.get("RELEASE_TAG"),
        help="release tag, e.g. v0.15.0 (default: $RELEASE_TAG)",
    )
    parser.add_argument("--package-init", type=Path, default=_PACKAGE_INIT)
    parser.add_argument(
        "--repo",
        default=os.environ.get("GITHUB_REPOSITORY"),
        help="owner/name whose latest release is compared (default: $GITHUB_REPOSITORY)",
    )
    parser.add_argument(
        "--support-line",
        metavar="BRANCH",
        help="check that BRANCH (release/X.Y.x) keeps the stored formats of vX.Y.0, and nothing else",
    )
    parser.add_argument("--repo-root", type=Path, default=_REPO_ROOT, help=argparse.SUPPRESS)
    return parser


def _main_support_line(root: Path, branch: str) -> int:
    try:
        base_tag, moved = check_support_line(root, branch)
    except ReleaseTagError as exc:
        print(exc, file=sys.stderr)
        return 1
    if moved:
        print(f"{branch} changes a stored format of {base_tag}:", file=sys.stderr)
        for line in moved:
            print(f"  {line}", file=sys.stderr)
        print("A support line takes no store migration.", file=sys.stderr)
        return 1
    print(f"{branch} keeps every stored format of {base_tag}")
    return 0


def _decide_latest(kind: ReleaseKind, repo: str | None) -> bool:
    if kind.is_prerelease:
        return False
    if not repo:
        print("No repository to look up the latest release in: not marked Latest")
        return False
    latest_tag = fetch_latest_release_tag(repo)
    latest = is_latest_release(kind, latest_tag)
    if latest_tag is None:
        print(f"Could not read the latest release of {repo}: not marked Latest")
    elif not latest:
        print(f"Below the latest release {latest_tag}: not marked Latest")
    return latest


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.support_line:
        return _main_support_line(args.repo_root, args.support_line)
    if not args.tag:
        print("No release tag given: pass --tag or set RELEASE_TAG", file=sys.stderr)
        return 1
    try:
        kind = classify_release(args.tag, read_package_version(args.package_init))
    except ReleaseTagError as exc:
        print(exc, file=sys.stderr)
        return 1
    label = "a pre-release" if kind.is_prerelease else "a final release"
    print(f"Release tag {args.tag} matches package version {kind.version}, {label}")
    _write_step_output(kind, latest=_decide_latest(kind, args.repo))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
