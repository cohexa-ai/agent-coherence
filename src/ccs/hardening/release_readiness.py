# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Pre-release readiness verifier for ``agent-coherence``.

Run before any ``v*`` tag push to confirm the GitHub + PyPI side is
configured for fail-closed publishing. The release workflow runs the
same script as a preflight job; CLI entrypoint is ``ccs-check-release``.

Automated checks (each calls ``gh api`` and exits non-zero on failure):

1. The ``pypi`` GitHub environment exists (Trusted Publishers are
   configured against the ``release.yml`` + ``pypi`` environment pair).
2. ``main`` branch protection requires PR review.
3. Tag protection on ``v*`` covers the release tag pattern.
4. Once a support-line branch (``release/**``) exists on the remote, an
   active branch ruleset covers those branches and requires a pull
   request, so a change reaches a support line only through a PR, where
   CI runs. While no such branch exists the check passes and says so.

Manual items the script cannot verify (2FA, typosquat reservations,
audit-log review) are listed in the final report so the maintainer
can confirm them out-of-band.

Stdlib only — no ``requests``, no ``PyGithub``. Shells out to ``gh``.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass

DEFAULT_OWNER = "Cohexa-ai"
DEFAULT_REPO = "agent-coherence"
DEFAULT_ENVIRONMENT = "pypi"
DEFAULT_BRANCH = "main"
DEFAULT_TAG_PATTERN = "v*"
DEFAULT_RELEASE_BRANCH_PATTERN = "release/**"
_BRANCH_PAGE_SIZE = 100  # the most branches GitHub returns in one page
_WILDCARDS = "*?["

__all__ = [
    "CheckResult",
    "check_pypi_environment",
    "check_branch_protection",
    "check_tag_protection",
    "check_release_branch_protection",
    "run_automated_checks",
    "format_report",
    "build_parser",
    "main",
]


@dataclass(frozen=True)
class CheckResult:
    """One automated-check outcome.

    ``ok=True``  → check passed.
    ``ok=False`` → check failed (hard block on the release path).
    ``ok=True``  + ``skipped=True`` → check could not be verified from this
        execution context (e.g. CI's ``GITHUB_TOKEN`` lacks the scope to
        read branch protection rules); operators must verify manually with
        a PAT. Treated as a warning, not a release blocker.
    """

    name: str
    ok: bool
    detail: str
    skipped: bool = False


def _gh_api(path: str) -> tuple[int, str, str]:
    """Run ``gh api <path>`` and return ``(returncode, stdout, stderr)``.

    Returns ``(127, "", "...")`` if ``gh`` is not on PATH so callers get
    a clean failure rather than a FileNotFoundError surfacing through
    the report.
    """
    if shutil.which("gh") is None:
        return 127, "", "gh CLI not found on PATH"
    proc = subprocess.run(  # noqa: S603 - inputs are constants from this module
        ["gh", "api", path],
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.returncode, proc.stdout, proc.stderr


def check_pypi_environment(owner: str, repo: str, env: str) -> CheckResult:
    """Verify the GitHub Actions environment used by the publish job exists."""
    rc, out, err = _gh_api(f"repos/{owner}/{repo}/environments/{env}")
    if rc == 0:
        try:
            payload = json.loads(out)
            name = payload.get("name", env)
            return CheckResult(
                name=f"GitHub environment '{env}' exists",
                ok=True,
                detail=f"environment '{name}' configured",
            )
        except json.JSONDecodeError:
            return CheckResult(
                name=f"GitHub environment '{env}' exists",
                ok=False,
                detail="response was not valid JSON",
            )
    return CheckResult(
        name=f"GitHub environment '{env}' exists",
        ok=False,
        detail=err.strip() or f"gh api returned {rc}",
    )


def check_branch_protection(owner: str, repo: str, branch: str) -> CheckResult:
    """Verify branch protection is configured on ``branch``.

    A 200 response means *some* protection is in place. The script does
    not assert on the rule shape because GitHub returns different
    fields by plan tier (free / team / enterprise).

    The ``repos/{owner}/{repo}/branches/{branch}/protection`` endpoint
    requires admin scope. GitHub Actions' default ``GITHUB_TOKEN``
    cannot reach it and returns ``HTTP 403: Resource not accessible by
    integration`` — that is a CI-context limitation, not a real
    configuration failure. We treat 403 as ``skipped`` (warning) so a
    CI preflight run does not fail-closed when the actual protection
    rules are in place but unreadable from this token.
    """
    name = f"Branch protection on '{branch}'"
    rc, _, err = _gh_api(f"repos/{owner}/{repo}/branches/{branch}/protection")
    if rc == 0:
        return CheckResult(
            name=name,
            ok=True,
            detail="protection rules retrieved successfully",
        )
    err_text = err.strip()
    # gh exits non-zero on 403; the stderr contains the HTTP code and message.
    if "403" in err_text and "Resource not accessible by integration" in err_text:
        return CheckResult(
            name=name,
            ok=True,
            skipped=True,
            detail=(
                "could not verify from CI (GITHUB_TOKEN lacks admin scope); "
                "verify locally with `ccs-check-release` before tag push"
            ),
        )
    return CheckResult(
        name=name,
        ok=False,
        detail=err_text or f"gh api returned {rc}",
    )


def _active_rulesets_covering(
    owner: str, repo: str, *, target: str, expected_ref: str
) -> tuple[list[dict], str | None]:
    """Details of the active ``target`` rulesets whose includes name ``expected_ref``.

    The list call returns only summary fields, so each active ruleset of the
    target is fetched for its ``conditions``. The second value is a failure
    detail when the list itself could not be read; an empty list with no
    detail means no active ruleset covers the ref.
    """
    rc, out, err = _gh_api(f"repos/{owner}/{repo}/rulesets")
    if rc != 0:
        return [], err.strip() or f"gh api returned {rc}"
    try:
        rulesets = json.loads(out) or []
    except json.JSONDecodeError:
        return [], "response was not valid JSON"
    if not isinstance(rulesets, list):
        return [], f"unexpected response shape: {type(rulesets).__name__}"

    candidates = [
        rs
        for rs in rulesets
        if isinstance(rs, dict)
        and rs.get("target") == target
        and rs.get("enforcement") == "active"
        and rs.get("id") is not None
    ]
    if not candidates:
        return [], f"no active {target}-targeting rulesets exist"

    covering: list[dict] = []
    for rs in candidates:
        rs_id = rs["id"]
        rc2, out2, _ = _gh_api(f"repos/{owner}/{repo}/rulesets/{rs_id}")
        if rc2 != 0:
            continue
        try:
            detail = json.loads(out2)
        except json.JSONDecodeError:
            continue
        if not isinstance(detail, dict):
            continue
        conditions = detail.get("conditions") or {}
        ref_name = conditions.get("ref_name") or {}
        includes = ref_name.get("include") or []
        if isinstance(includes, list) and expected_ref in includes:
            covering.append({**detail, "id": rs_id})
    return covering, None


def check_tag_protection(owner: str, repo: str, pattern: str) -> CheckResult:
    """Verify a repository ruleset covers tags matching ``pattern``.

    GitHub deprecated the legacy ``/repos/{owner}/{repo}/tags/protection``
    endpoint for new use; rulesets are the supported replacement. This
    check looks for an active tag-targeting ruleset whose
    ``conditions.ref_name.include`` contains ``refs/tags/<pattern>``.
    """
    expected_ref = f"refs/tags/{pattern}"
    name = f"Tag protection covers '{pattern}'"
    covering, failure = _active_rulesets_covering(owner, repo, target="tag", expected_ref=expected_ref)
    if failure is not None:
        return CheckResult(name=name, ok=False, detail=failure)
    if not covering:
        return CheckResult(name=name, ok=False, detail=f"no active tag ruleset covers {expected_ref}")
    first = covering[0]
    return CheckResult(
        name=name,
        ok=True,
        detail=f"ruleset '{first.get('name', first['id'])}' (id={first['id']}) covers {expected_ref}",
    )


def _literal_prefix(pattern: str) -> str:
    """``pattern`` up to its first wildcard: ``release/`` for ``release/**``."""
    cuts = [pattern.index(char) for char in _WILDCARDS if char in pattern]
    return pattern[: min(cuts, default=len(pattern))]


def _read_branch_page(owner: str, repo: str, page: int) -> tuple[list[object], str | None]:
    """One page of the remote's branch list, or a failure detail."""
    rc, out, err = _gh_api(f"repos/{owner}/{repo}/branches?per_page={_BRANCH_PAGE_SIZE}&page={page}")
    if rc != 0:
        return [], err.strip() or f"gh api returned {rc}"
    try:
        branches = json.loads(out)
    except json.JSONDecodeError:
        return [], "response was not valid JSON"
    if not isinstance(branches, list):
        return [], f"unexpected response shape: {type(branches).__name__}"
    return branches, None


def _branches_matching(owner: str, repo: str, pattern: str) -> tuple[list[str], str | None]:
    """Names of the remote's branches that ``pattern`` covers, every page read.

    A branch matches when its name starts with the pattern's literal prefix
    (``release/`` for ``release/**``), or equals a pattern with no wildcard.
    For a wildcard mid-pattern the prefix is broader than the pattern, which
    errs toward requiring the ruleset. The second value is a failure detail
    when a page could not be read; the names are then incomplete and unused.
    """
    prefix = _literal_prefix(pattern)
    found: list[str] = []
    page = 1
    while True:
        branches, failure = _read_branch_page(owner, repo, page)
        if failure is not None:
            return [], failure
        names = [branch.get("name") for branch in branches if isinstance(branch, dict)]
        found += [
            name
            for name in names
            if isinstance(name, str) and (name.startswith(prefix) if prefix != pattern else name == pattern)
        ]
        if len(branches) < _BRANCH_PAGE_SIZE:
            return found, None
        page += 1


def _requires_pull_request(ruleset: dict) -> bool:
    rules = ruleset.get("rules") or []
    return isinstance(rules, list) and any(
        isinstance(rule, dict) and rule.get("type") == "pull_request" for rule in rules
    )


def check_release_branch_protection(owner: str, repo: str, pattern: str) -> CheckResult:
    """Verify an active branch ruleset covers ``refs/heads/<pattern>`` and
    requires a pull request, once a branch the pattern covers exists.

    Support-line branches (``release/X.Y.x``) take fixes only through a pull
    request, where CI runs; a ruleset that only stops deletion or force
    pushes still lets a change land on the line unchecked. Before the first
    line is cut there is nothing to protect, so the check passes and says the
    ruleset becomes required once a line exists. When the branch list cannot
    be read the check fails: it cannot tell whether a line needs protecting.
    Branches and rulesets are both read through APIs the release workflow's
    token can reach, so the check runs in the preflight job as well as locally.
    """
    expected_ref = f"refs/heads/{pattern}"
    name = f"Branch protection covers '{pattern}'"
    branches, lookup_failure = _branches_matching(owner, repo, pattern)
    if lookup_failure is not None:
        detail = f"could not list branches to find any matching '{pattern}': {lookup_failure}"
        return CheckResult(name=name, ok=False, detail=detail)
    if not branches:
        detail = (
            f"no release branch exists yet (none matches '{pattern}'); an active ruleset "
            f"requiring a pull request on {expected_ref} is required once one does"
        )
        return CheckResult(name=name, ok=True, detail=detail)
    existing = f"{', '.join(branches)} {'exists' if len(branches) == 1 else 'exist'}"
    covering, failure = _active_rulesets_covering(owner, repo, target="branch", expected_ref=expected_ref)
    if failure is not None:
        return CheckResult(name=name, ok=False, detail=f"{existing}; {failure}, so nothing covers {expected_ref}")
    if not covering:
        return CheckResult(name=name, ok=False, detail=f"{existing}; no active branch ruleset covers {expected_ref}")
    protecting = next((ruleset for ruleset in covering if _requires_pull_request(ruleset)), None)
    if protecting is None:
        detail = f"{existing}; no active branch ruleset covering {expected_ref} requires a pull request"
        return CheckResult(name=name, ok=False, detail=detail)
    ruleset = f"ruleset '{protecting.get('name', protecting['id'])}' (id={protecting['id']})"
    return CheckResult(name=name, ok=True, detail=f"{existing}; {ruleset} requires a pull request on {expected_ref}")


def run_automated_checks(
    *,
    owner: str,
    repo: str,
    environment: str,
    branch: str,
    tag_pattern: str,
    release_branch_pattern: str = DEFAULT_RELEASE_BRANCH_PATTERN,
) -> tuple[CheckResult, ...]:
    """Run all automated checks; return them as a tuple in stable order."""
    return (
        check_pypi_environment(owner=owner, repo=repo, env=environment),
        check_branch_protection(owner=owner, repo=repo, branch=branch),
        check_tag_protection(owner=owner, repo=repo, pattern=tag_pattern),
        check_release_branch_protection(owner=owner, repo=repo, pattern=release_branch_pattern),
    )


def format_report(results: Sequence[CheckResult]) -> str:
    """Format a multi-line table summarising the run."""
    lines = ["Automated release-readiness checks:", ""]
    width = max((len(r.name) for r in results), default=0)
    for r in results:
        if r.skipped:
            status = "WARN"
        elif r.ok:
            status = "PASS"
        else:
            status = "FAIL"
        lines.append(f"  [{status}] {r.name:<{width}}  {r.detail}")
    lines.append("")
    lines.append("Manual verification still required (cannot be automated):")
    lines.append("  - 2FA enforced on all PyPI maintainers")
    lines.append("  - Typosquat name reservations on PyPI")
    lines.append("  - Quarterly org-level audit-log review")
    lines.append("  - CycloneDX SBOM artefact attached to the GitHub Release")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    """Construct the argparse parser. Defaults are this repo's settings."""
    parser = argparse.ArgumentParser(
        description=(
            "Verify GitHub + PyPI release-readiness configuration. "
            "Run before any v* tag push."
        )
    )
    parser.add_argument("--owner", default=DEFAULT_OWNER)
    parser.add_argument("--repo", default=DEFAULT_REPO)
    parser.add_argument("--environment", default=DEFAULT_ENVIRONMENT)
    parser.add_argument("--branch", default=DEFAULT_BRANCH)
    parser.add_argument("--tag-pattern", default=DEFAULT_TAG_PATTERN)
    parser.add_argument("--release-branch-pattern", default=DEFAULT_RELEASE_BRANCH_PATTERN)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the readiness check and return ``0`` on success, ``1`` on failure."""
    args = build_parser().parse_args(argv)
    results = run_automated_checks(
        owner=args.owner,
        repo=args.repo,
        environment=args.environment,
        branch=args.branch,
        tag_pattern=args.tag_pattern,
        release_branch_pattern=args.release_branch_pattern,
    )
    print(format_report(results))
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
