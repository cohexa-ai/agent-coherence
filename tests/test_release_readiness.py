# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for ``ccs.hardening.release_readiness``.

Covers the four automated ``gh api`` checks plus the report formatter.
``_gh_api`` is monkeypatched throughout so the suite never shells out
to the real ``gh`` binary.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
import yaml

from ccs.hardening import release_readiness

# -------------------------------------------------------------------- #
# Helpers
# -------------------------------------------------------------------- #


def _gh_stub(rc: int, stdout: str = "", stderr: str = ""):
    """Return a ``_gh_api`` replacement that always yields the given tuple."""

    def _stub(path: str) -> tuple[int, str, str]:  # noqa: ARG001
        return rc, stdout, stderr

    return _stub


def _routed_gh_stub(routes: dict[str, tuple[int, str, str]]):
    """Return a ``_gh_api`` replacement that dispatches by api path."""

    def _stub(path: str) -> tuple[int, str, str]:
        if path not in routes:
            raise AssertionError(f"unexpected gh api path: {path!r}")
        return routes[path]

    return _stub


# -------------------------------------------------------------------- #
# Individual checks
# -------------------------------------------------------------------- #


def test_pypi_environment_check_passes_on_200(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness,
        "_gh_api",
        _gh_stub(0, json.dumps({"name": "pypi"})),
    )
    result = release_readiness.check_pypi_environment("o", "r", "pypi")
    assert result.ok is True
    assert "pypi" in result.name


def test_pypi_environment_check_fails_on_404(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness,
        "_gh_api",
        _gh_stub(1, "", "HTTP 404: Not Found"),
    )
    result = release_readiness.check_pypi_environment("o", "r", "pypi")
    assert result.ok is False
    assert "404" in result.detail


def test_pypi_environment_check_fails_on_malformed_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness, "_gh_api", _gh_stub(0, "not-json")
    )
    result = release_readiness.check_pypi_environment("o", "r", "pypi")
    assert result.ok is False
    assert "valid JSON" in result.detail


def test_branch_protection_check_passes_on_200(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness, "_gh_api", _gh_stub(0, json.dumps({"required": True}))
    )
    result = release_readiness.check_branch_protection("o", "r", "main")
    assert result.ok is True


def test_branch_protection_check_fails_on_404(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness, "_gh_api", _gh_stub(1, "", "HTTP 404: Not Found")
    )
    result = release_readiness.check_branch_protection("o", "r", "main")
    assert result.ok is False


def test_branch_protection_check_skips_on_403_integration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GitHub Actions GITHUB_TOKEN cannot read branch protection (requires
    admin scope, PAT-only). We treat 403 as a [WARN] skipped check so the
    preflight does not fail-closed in CI; operators verify locally."""
    monkeypatch.setattr(
        release_readiness,
        "_gh_api",
        _gh_stub(1, "", "HTTP 403: Resource not accessible by integration"),
    )
    result = release_readiness.check_branch_protection("o", "r", "main")
    assert result.ok is True
    assert result.skipped is True
    assert "verify locally" in result.detail


def test_branch_protection_check_fails_on_other_403(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the specific 'Resource not accessible by integration' 403 is
    treated as a skip — other 403s (e.g. token revoked, repo private) are
    still hard failures."""
    monkeypatch.setattr(
        release_readiness,
        "_gh_api",
        _gh_stub(1, "", "HTTP 403: Forbidden"),
    )
    result = release_readiness.check_branch_protection("o", "r", "main")
    assert result.ok is False
    assert result.skipped is False


def _ruleset_routes(
    owner: str,
    repo: str,
    *,
    list_payload: list[dict[str, Any]],
    detail_payloads: dict[int, dict[str, Any]] | None = None,
) -> dict[str, tuple[int, str, str]]:
    """Build a routing table for the rulesets list + per-ruleset detail calls."""
    routes: dict[str, tuple[int, str, str]] = {
        f"repos/{owner}/{repo}/rulesets": (0, json.dumps(list_payload), "")
    }
    for rs_id, detail in (detail_payloads or {}).items():
        routes[f"repos/{owner}/{repo}/rulesets/{rs_id}"] = (
            0, json.dumps(detail), ""
        )
    return routes


def test_tag_protection_check_passes_when_active_tag_ruleset_covers_pattern(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routes = _ruleset_routes(
        "o",
        "r",
        list_payload=[
            {"id": 42, "target": "tag", "enforcement": "active",
             "name": "Protect v* release tags"},
            {"id": 43, "target": "branch", "enforcement": "active",
             "name": "Main protection"},
        ],
        detail_payloads={
            42: {
                "id": 42,
                "name": "Protect v* release tags",
                "conditions": {
                    "ref_name": {
                        "include": ["refs/tags/v*"],
                        "exclude": [],
                    }
                },
            },
        },
    )
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_tag_protection("o", "r", "v*")
    assert result.ok is True
    assert "refs/tags/v*" in result.detail


def test_tag_protection_check_fails_when_no_tag_rulesets_exist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routes = _ruleset_routes(
        "o",
        "r",
        list_payload=[
            {"id": 1, "target": "branch", "enforcement": "active",
             "name": "Branch only"},
        ],
    )
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_tag_protection("o", "r", "v*")
    assert result.ok is False
    assert "no active tag-targeting rulesets" in result.detail


def test_tag_protection_check_fails_when_ruleset_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routes = _ruleset_routes(
        "o",
        "r",
        list_payload=[
            {"id": 7, "target": "tag", "enforcement": "disabled",
             "name": "Inactive tag rule"},
        ],
    )
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_tag_protection("o", "r", "v*")
    assert result.ok is False
    assert "no active tag-targeting rulesets" in result.detail


def test_tag_protection_check_fails_when_pattern_not_in_includes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routes = _ruleset_routes(
        "o",
        "r",
        list_payload=[
            {"id": 11, "target": "tag", "enforcement": "active",
             "name": "Release tags"},
        ],
        detail_payloads={
            11: {
                "id": 11,
                "name": "Release tags",
                "conditions": {
                    "ref_name": {
                        "include": ["refs/tags/release-*"],
                        "exclude": [],
                    }
                },
            },
        },
    )
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_tag_protection("o", "r", "v*")
    assert result.ok is False
    assert "no active tag ruleset covers refs/tags/v*" in result.detail


def test_tag_protection_check_fails_on_non_list_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness,
        "_gh_api",
        _gh_stub(0, json.dumps({"message": "Not Found"})),
    )
    result = release_readiness.check_tag_protection("o", "r", "v*")
    assert result.ok is False
    assert "unexpected response shape" in result.detail


def test_tag_protection_check_fails_when_list_call_404s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness,
        "_gh_api",
        _gh_stub(1, "", "HTTP 404: Not Found"),
    )
    result = release_readiness.check_tag_protection("o", "r", "v*")
    assert result.ok is False
    assert "404" in result.detail


# -------------------------------------------------------------------- #
# Support-line branches (release/X.Y.x) are protected
# -------------------------------------------------------------------- #

_RELEASE_BRANCH = "release/0.17.x"
_CI_CHECK = release_readiness.SUPPORT_LINE_STATUS_CHECK
_SUPPORT_LINE_COMMAND = "python tools/check_release_tag.py --support-line"
_CI_WORKFLOW = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml"


def _branches_path(owner: str, repo: str, page: int) -> str:
    return f"repos/{owner}/{repo}/branches?per_page=100&page={page}"


def _rules_path(branch: str, page: int) -> str:
    return f"repos/o/r/rules/branches/{branch}?per_page=100&page={page}"


def _branch_list_routes(
    owner: str, repo: str, pages: Sequence[Sequence[str]]
) -> dict[str, tuple[int, str, str]]:
    """Routes for the paginated branch list, one route per page of names."""
    return {
        _branches_path(owner, repo, number): (0, json.dumps([{"name": name} for name in names]), "")
        for number, names in enumerate(pages, start=1)
    }


def _rule(rule_type: str, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
    """One entry of GitHub's ``rules/branches/{branch}`` answer, as measured."""
    entry: dict[str, Any] = {
        "type": rule_type,
        "ruleset_source_type": "Repository",
        "ruleset_source": "o/r",
        "ruleset_id": 31,
    }
    return entry if parameters is None else {**entry, "parameters": parameters}


def _status_checks(*contexts: str) -> dict[str, Any]:
    checks = [{"context": context, "integration_id": 15368} for context in contexts]
    return _rule(
        "required_status_checks",
        {"strict_required_status_checks_policy": False, "required_status_checks": checks},
    )


_PULL_REQUEST = _rule("pull_request", {"required_approving_review_count": 0})
_PROTECTED = [_rule("deletion"), _PULL_REQUEST, _status_checks("Lint", _CI_CHECK)]


def _check_release_branches(
    monkeypatch: pytest.MonkeyPatch,
    rules: dict[str, list[dict[str, Any]]] | None = None,
    *,
    branch_pages: Sequence[Sequence[str]] = (("main", "dev", _RELEASE_BRANCH),),
) -> release_readiness.CheckResult:
    """Run the check on a repository whose branches are ``branch_pages`` and
    whose effective rules, per branch, are ``rules`` (one page each). Any other
    call, a rulesets read included, fails the test."""
    routes = {
        **_branch_list_routes("o", "r", branch_pages),
        **{_rules_path(branch, 1): (0, json.dumps(entries), "") for branch, entries in (rules or {}).items()},
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    return release_readiness.check_release_branch_protection("o", "r")


def test_release_branch_check_passes_while_no_release_branch_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Before the first line is cut nothing needs the ruleset, so a release
    is not blocked on it. Names that only contain ``release`` are no line."""
    result = _check_release_branches(
        monkeypatch, branch_pages=(("main", "dev", "feat/release-notes", "releases/old"),)
    )
    assert result.ok is True
    assert result.skipped is False
    assert "no release branch exists yet" in result.detail
    assert "required once one does" in result.detail


@pytest.mark.parametrize(
    "branch",
    ["release/v0.16.1", "release/0.17", "release/0.17.1", "release/v0.17.x", "release/0.17.x-fix", "x/release/0.17.x"],
)
def test_release_branch_check_counts_only_support_line_names(
    monkeypatch: pytest.MonkeyPatch, branch: str
) -> None:
    """Past releases went through ``release/vX.Y.Z`` pull-request branches;
    those, and any name that is not exactly ``release/X.Y.x``, are no line, so
    their rules are not read."""
    result = _check_release_branches(monkeypatch, branch_pages=(("main", branch),))
    assert result.ok is True
    assert "no release branch exists yet" in result.detail


def test_release_branch_check_passes_when_github_requires_a_pull_request_and_the_ci_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_release_branches(monkeypatch, {_RELEASE_BRANCH: _PROTECTED})
    assert result.ok is True
    assert result.skipped is False
    assert _RELEASE_BRANCH in result.detail
    assert _CI_CHECK in result.detail


def test_release_branch_check_fails_when_no_rule_requires_a_pull_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A line whose rules stop deletion and require the check, but not a pull
    request, still takes a direct push that no CI run checked."""
    result = _check_release_branches(
        monkeypatch, {_RELEASE_BRANCH: [_rule("deletion"), _status_checks(_CI_CHECK)]}
    )
    assert result.ok is False
    assert result.skipped is False
    assert _RELEASE_BRANCH in result.detail
    assert "pull request" in result.detail


@pytest.mark.parametrize(
    "rules",
    [
        [_PULL_REQUEST],
        [_PULL_REQUEST, _status_checks("Lint", "Tests (Python 3.11)")],
        [_PULL_REQUEST, _status_checks("architecture")],
        [_PULL_REQUEST, _status_checks(_CI_CHECK.lower())],
        [_PULL_REQUEST, _status_checks()],
    ],
    ids=["no-status-rule", "other-checks", "job-id", "other-case", "empty-checks"],
)
def test_release_branch_check_fails_unless_the_ci_check_is_required(
    monkeypatch: pytest.MonkeyPatch, rules: list[dict[str, Any]]
) -> None:
    """A pull request alone does not stop a fix that changes a stored format:
    the rules must require the CI check that compares them, by its exact name."""
    result = _check_release_branches(monkeypatch, {_RELEASE_BRANCH: rules})
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail
    assert f"'{_CI_CHECK}' status check" in result.detail


def test_release_branch_check_fails_on_classic_branch_protection_and_names_a_ruleset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GitHub's rule answer leaves classic branch protection out, and the
    release token cannot read it: a line protected only that way fails, and
    the maintainer is told to protect it with a ruleset."""
    routes = {
        _branches_path("o", "r", 1): (0, json.dumps([{"name": _RELEASE_BRANCH, "protected": True}]), ""),
        _rules_path(_RELEASE_BRANCH, 1): (0, json.dumps([]), ""),
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r")
    assert result.ok is False
    assert result.skipped is False
    assert "classic branch protection" in result.detail
    assert "branch ruleset" in result.detail


def test_release_branch_check_checks_every_support_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_release_branches(
        monkeypatch,
        {"release/0.16.x": _PROTECTED, _RELEASE_BRANCH: [_PULL_REQUEST]},
        branch_pages=(("main", "release/0.16.x", _RELEASE_BRANCH),),
    )
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail
    assert "release/0.16.x" not in result.detail


def test_release_branch_check_reads_every_page_of_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A line listed past the first page still needs its ruleset."""
    first_page = [f"feat/topic-{number}" for number in range(100)]
    result = _check_release_branches(
        monkeypatch, {_RELEASE_BRANCH: []}, branch_pages=(first_page, [_RELEASE_BRANCH])
    )
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail


def test_release_branch_check_reads_every_page_of_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rules that protect the line may come after a full first page."""
    routes = {
        **_branch_list_routes("o", "r", [("main", _RELEASE_BRANCH)]),
        _rules_path(_RELEASE_BRANCH, 1): (0, json.dumps([_rule("deletion")] * 100), ""),
        _rules_path(_RELEASE_BRANCH, 2): (0, json.dumps([_PULL_REQUEST, _status_checks(_CI_CHECK)]), ""),
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r")
    assert result.ok is True


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ((1, "", "HTTP 403: Resource not accessible by integration"), "HTTP 403"),
        ((0, "not-json", ""), "not valid JSON"),
        ((0, json.dumps({"message": "Not Found"}), ""), "unexpected response shape"),
        ((0, json.dumps([_RELEASE_BRANCH]), ""), "unexpected response shape"),
        ((0, json.dumps([{"commit": {}}]), ""), "unexpected response shape"),
    ],
    ids=["gh-fails", "not-json", "not-a-list", "entry-not-an-object", "entry-without-a-name"],
)
def test_release_branch_check_fails_when_the_branch_lookup_fails(
    monkeypatch: pytest.MonkeyPatch, response: tuple[int, str, str], expected: str
) -> None:
    """Cannot tell whether a line exists is not "no line exists": the check
    fails and says why, before it reads any rules."""
    routes = {_branches_path("o", "r", 1): response}
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r")
    assert result.ok is False
    assert result.skipped is False
    assert "could not tell" in result.detail
    assert expected in result.detail


def test_release_branch_check_fails_when_a_later_page_of_branches_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routes = {
        **_branch_list_routes("o", "r", [[f"feat/topic-{number}" for number in range(100)]]),
        _branches_path("o", "r", 2): (1, "", "HTTP 502: Bad Gateway"),
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r")
    assert result.ok is False
    assert "could not tell" in result.detail
    assert "HTTP 502" in result.detail


_SATISFIED = [_PULL_REQUEST, _status_checks(_CI_CHECK)]


@pytest.mark.parametrize(
    "answer",
    [
        (1, "", "HTTP 500: Server Error"),
        (0, "not json", ""),
        (0, json.dumps({"message": "Not Found"}), ""),
        (0, json.dumps([*_SATISFIED, "pull_request"]), ""),
        (0, json.dumps([*_SATISFIED, {"ruleset_id": 31}]), ""),
        (0, json.dumps([*_SATISFIED, _rule("required_status_checks")]), ""),
        (0, json.dumps([*_SATISFIED, _rule("required_status_checks", {"required_status_checks": "x"})]), ""),
        (0, json.dumps([*_SATISFIED, _rule("required_status_checks", {"required_status_checks": [{}]})]), ""),
    ],
    ids=[
        "gh-fails",
        "not-json",
        "not-a-list",
        "rule-not-an-object",
        "rule-without-a-type",
        "status-rule-without-parameters",
        "status-checks-not-a-list",
        "status-check-without-a-context",
    ],
)
def test_release_branch_check_fails_when_the_rules_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch, answer: tuple[int, str, str]
) -> None:
    """An answer the check cannot read in full may hide a missing rule, so it
    fails and says it could not tell, even beside rules that would pass."""
    routes = {
        **_branch_list_routes("o", "r", [("main", _RELEASE_BRANCH)]),
        _rules_path(_RELEASE_BRANCH, 1): answer,
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r")
    assert result.ok is False
    assert result.skipped is False
    assert _RELEASE_BRANCH in result.detail
    assert "could not tell" in result.detail


def test_the_required_ci_check_is_the_job_that_checks_a_support_line() -> None:
    """The check requires a line's rules to name one CI check. That name must
    stay the ``name:`` of the ci.yml job that runs the stored-format check on
    pull requests into the line, and the job must report the step's failure:
    GitHub counts a skipped job as passing a required check, and a step that
    may fail leaves its job green."""
    jobs = yaml.safe_load(_CI_WORKFLOW.read_text())["jobs"]
    named = [job for job in jobs.values() if job.get("name") == _CI_CHECK]
    assert len(named) == 1, f"{len(named)} ci.yml jobs are named {_CI_CHECK!r}"
    job = named[0]
    assert "if" not in job
    assert "continue-on-error" not in job
    steps = [step for step in job["steps"] if _SUPPORT_LINE_COMMAND in step.get("run", "")]
    assert len(steps) == 1, f"{_CI_CHECK!r} runs {len(steps)} {_SUPPORT_LINE_COMMAND!r} steps"
    assert "continue-on-error" not in steps[0]


# -------------------------------------------------------------------- #
# Aggregate + CLI
# -------------------------------------------------------------------- #


def _all_ok_routes(owner: str, repo: str) -> dict[str, tuple[int, str, str]]:
    return {
        **_branch_list_routes(owner, repo, [("main", _RELEASE_BRANCH)]),
        f"repos/{owner}/{repo}/environments/pypi": (
            0, json.dumps({"name": "pypi"}), ""
        ),
        f"repos/{owner}/{repo}/branches/main/protection": (
            0, json.dumps({"required": True}), ""
        ),
        f"repos/{owner}/{repo}/rulesets": (
            0,
            json.dumps([
                {"id": 99, "target": "tag", "enforcement": "active",
                 "name": "Protect v* release tags"},
            ]),
            "",
        ),
        f"repos/{owner}/{repo}/rules/branches/{_RELEASE_BRANCH}?per_page=100&page=1": (
            0, json.dumps(_PROTECTED), ""
        ),
        f"repos/{owner}/{repo}/rulesets/99": (
            0,
            json.dumps({
                "id": 99,
                "name": "Protect v* release tags",
                "conditions": {
                    "ref_name": {"include": ["refs/tags/v*"], "exclude": []}
                },
            }),
            "",
        ),
    }


def test_run_automated_checks_all_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        release_readiness, "_gh_api", _routed_gh_stub(_all_ok_routes("o", "r"))
    )
    results = release_readiness.run_automated_checks(
        owner="o", repo="r", environment="pypi", branch="main", tag_pattern="v*",
    )
    assert all(r.ok for r in results)
    assert len(results) == 4


def test_main_exits_zero_when_all_checks_pass(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(
        release_readiness, "_gh_api", _routed_gh_stub(_all_ok_routes("o", "r"))
    )
    rc = release_readiness.main(["--owner", "o", "--repo", "r"])
    assert rc == 0
    captured = capsys.readouterr().out
    assert "Automated release-readiness checks" in captured
    assert "Manual verification still required" in captured


def test_main_exits_nonzero_when_any_check_fails(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    routes = _all_ok_routes("o", "r")
    routes["repos/o/r/branches/main/protection"] = (1, "", "HTTP 404: Not Found")
    monkeypatch.setattr(
        release_readiness, "_gh_api", _routed_gh_stub(routes)
    )
    rc = release_readiness.main(["--owner", "o", "--repo", "r"])
    assert rc == 1
    captured = capsys.readouterr().out
    assert "FAIL" in captured


def test_main_exits_nonzero_when_release_branches_are_unprotected(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    routes = _all_ok_routes("o", "r")
    routes[_rules_path(_RELEASE_BRANCH, 1)] = (0, json.dumps([_rule("deletion")]), "")
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    rc = release_readiness.main(["--owner", "o", "--repo", "r"])
    assert rc == 1
    captured = capsys.readouterr().out
    assert captured.count("[FAIL]") == 1
    assert f"{_RELEASE_BRANCH}: " in captured


def test_main_handles_missing_gh_binary(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """When the real ``gh`` is missing, every check reports ``gh CLI not found``."""
    monkeypatch.setattr(
        release_readiness.shutil, "which", lambda _name: None
    )
    rc = release_readiness.main(["--owner", "o", "--repo", "r"])
    assert rc == 1
    captured = capsys.readouterr().out
    assert "gh CLI not found" in captured


def test_format_report_lists_manual_items() -> None:
    results = (
        release_readiness.CheckResult(name="x", ok=True, detail="ok"),
    )
    report = release_readiness.format_report(results)
    assert "Manual verification still required" in report
    assert "2FA" in report
    assert "Typosquat" in report
    assert "audit-log" in report
    assert "SBOM" in report
