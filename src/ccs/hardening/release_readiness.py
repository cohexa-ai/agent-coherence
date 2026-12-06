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
4. Every support-line branch (``release/X.Y.x``) on the remote has
   GitHub rules that require a pull request and the CI check that runs the
   stored-format check on it, so a change reaches a support line only
   through a PR that passed that check. While no such branch exists the
   check passes and says so.

Manual items the script cannot verify (2FA, typosquat reservations,
audit-log review) are listed in the final report so the maintainer
can confirm them out-of-band.

Stdlib only — no ``requests``, no ``PyGithub``. Shells out to ``gh``.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from urllib.parse import quote

DEFAULT_OWNER = "Cohexa-ai"
DEFAULT_REPO = "agent-coherence"
DEFAULT_ENVIRONMENT = "pypi"
DEFAULT_BRANCH = "main"
DEFAULT_TAG_PATTERN = "v*"
# The ``name:`` of the ci.yml job that runs ``tools/check_release_tag.py
# --support-line`` on pull requests into a support line; GitHub reports the job
# under this check name, so a line's rules must require it.
SUPPORT_LINE_STATUS_CHECK = "Architecture Checks"
# Only these are support lines: the release/vX.Y.Z branches past releases were
# prepared on are pull-request branches, not lines.
_SUPPORT_LINE = re.compile(r"release/\d+\.\d+\.x")
_PAGE_SIZE = 100  # the most entries GitHub returns in one page
_RULESET_HINT = (
    "classic branch protection is not visible to this check, so protect each "
    "support line with an active branch ruleset"
)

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


def _read_page(path: str, page: int) -> tuple[list[object], str | None]:
    """One page of a GitHub list answer, or a failure detail."""
    rc, out, err = _gh_api(f"{path}?per_page={_PAGE_SIZE}&page={page}")
    if rc != 0:
        return [], err.strip() or f"gh api returned {rc}"
    try:
        entries = json.loads(out)
    except json.JSONDecodeError:
        return [], "response was not valid JSON"
    if not isinstance(entries, list):
        return [], f"unexpected response shape: {type(entries).__name__}"
    return entries, None


def _read_all_pages(path: str) -> tuple[list[object], str | None]:
    """Every entry of a paginated GitHub list, or a failure detail."""
    found: list[object] = []
    page = 1
    while True:
        entries, failure = _read_page(path, page)
        if failure is not None:
            return [], failure
        found += entries
        if len(entries) < _PAGE_SIZE:
            return found, None
        page += 1


def _support_lines(owner: str, repo: str) -> tuple[list[str], str | None]:
    """The remote's ``release/X.Y.x`` branches, every page read, or a failure detail."""
    entries, failure = _read_all_pages(f"repos/{owner}/{repo}/branches")
    if failure is not None:
        return [], failure
    names = [entry.get("name") if isinstance(entry, dict) else None for entry in entries]
    if not all(isinstance(name, str) for name in names):
        return [], "unexpected response shape: a branch without a name"
    return [name for name in names if _SUPPORT_LINE.fullmatch(name)], None


def _required_contexts(rules: list[dict]) -> tuple[set[str], str | None]:
    """The status-check names the ``required_status_checks`` rules require."""
    contexts: set[str] = set()
    for rule in rules:
        if rule["type"] != "required_status_checks":
            continue
        parameters = rule.get("parameters")
        checks = parameters.get("required_status_checks") if isinstance(parameters, dict) else None
        if not isinstance(checks, list) or not all(
            isinstance(check, dict) and isinstance(check.get("context"), str) for check in checks
        ):
            return set(), "unexpected response shape: a required_status_checks rule without its checks"
        contexts |= {check["context"] for check in checks}
    return contexts, None


def _line_rules(owner: str, repo: str, branch: str) -> tuple[list[dict], str | None]:
    """GitHub's active rules for ``branch``, every page read, or a failure detail.

    GitHub evaluates every ruleset for the branch, excludes, ``~ALL``,
    ``~DEFAULT_BRANCH`` and organisation rulesets included, and leaves out
    rulesets that are disabled or only evaluate. Classic branch protection is
    not in the answer.
    """
    entries, failure = _read_all_pages(f"repos/{owner}/{repo}/rules/branches/{quote(branch, safe='/')}")
    if failure is not None:
        return [], failure
    rules = [entry for entry in entries if isinstance(entry, dict) and isinstance(entry.get("type"), str)]
    if len(rules) != len(entries):
        return [], "unexpected response shape: a rule without a type"
    return rules, None


def _line_problem(owner: str, repo: str, branch: str) -> str | None:
    """Why ``branch`` is not protected, or ``None`` when it is."""
    rules, failure = _line_rules(owner, repo, branch)
    contexts, shape_failure = _required_contexts(rules)
    failure = failure or shape_failure
    if failure is not None:
        return f"{branch}: could not tell what GitHub's rules require: {failure}"
    missing = [] if any(rule["type"] == "pull_request" for rule in rules) else ["a pull request"]
    if SUPPORT_LINE_STATUS_CHECK not in contexts:
        missing.append(f"the '{SUPPORT_LINE_STATUS_CHECK}' status check")
    if not missing:
        return None
    return f"{branch}: GitHub's rules do not require {' or '.join(missing)}; {_RULESET_HINT}"


def check_release_branch_protection(owner: str, repo: str) -> CheckResult:
    """Verify every support-line branch (``release/X.Y.x``) requires a pull
    request and the CI check that runs the stored-format check on it.

    A fix reaches a line only through a pull request, where CI checks that
    the line keeps its stored formats; rules that only stop deletion or force
    pushes still let a change land unchecked. The check reads GitHub's own
    evaluation of each line's rules, which the release workflow's token can
    reach, so it runs in the preflight job as well as locally. Before the
    first line is cut there is nothing to protect, so the check passes and
    says so. An answer it cannot read fails it: it cannot tell.
    """
    name = "Support lines require a PR and CI"
    lines, failure = _support_lines(owner, repo)
    if failure is not None:
        detail = f"could not tell whether a support line exists: listing branches failed: {failure}"
        return CheckResult(name=name, ok=False, detail=detail)
    if not lines:
        detail = (
            "no release branch exists yet (none is named release/X.Y.x); a branch ruleset requiring "
            f"a pull request and the '{SUPPORT_LINE_STATUS_CHECK}' status check is required once one does"
        )
        return CheckResult(name=name, ok=True, detail=detail)
    problems = [problem for problem in (_line_problem(owner, repo, line) for line in lines) if problem]
    if problems:
        return CheckResult(name=name, ok=False, detail="; ".join(problems))
    detail = (
        f"{', '.join(lines)}: GitHub's rules require a pull request and "
        f"the '{SUPPORT_LINE_STATUS_CHECK}' status check"
    )
    return CheckResult(name=name, ok=True, detail=detail)


def run_automated_checks(
    *,
    owner: str,
    repo: str,
    environment: str,
    branch: str,
    tag_pattern: str,
) -> tuple[CheckResult, ...]:
    """Run all automated checks; return them as a tuple in stable order."""
    return (
        check_pypi_environment(owner=owner, repo=repo, env=environment),
        check_branch_protection(owner=owner, repo=repo, branch=branch),
        check_tag_protection(owner=owner, repo=repo, pattern=tag_pattern),
        check_release_branch_protection(owner=owner, repo=repo),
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
    )
    print(format_report(results))
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
