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
from typing import Any

import pytest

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
# Support-line branches (release/**) are protected
# -------------------------------------------------------------------- #

_RELEASE_REF = "refs/heads/release/**"
_RELEASE_BRANCH = "release/0.17.x"


def _branches_path(owner: str, repo: str, page: int) -> str:
    return f"repos/{owner}/{repo}/branches?per_page=100&page={page}"


def _branch_list_routes(
    owner: str, repo: str, pages: Sequence[Sequence[str]]
) -> dict[str, tuple[int, str, str]]:
    """Routes for the paginated branch list, one route per page of names."""
    return {
        _branches_path(owner, repo, number): (0, json.dumps([{"name": name} for name in names]), "")
        for number, names in enumerate(pages, start=1)
    }


def _branch_ruleset(
    rs_id: int,
    *,
    include: list[str],
    rules: list[dict[str, Any]],
    enforcement: str = "active",
) -> tuple[dict[str, Any], dict[str, Any]]:
    summary = {"id": rs_id, "target": "branch", "enforcement": enforcement, "name": f"rs-{rs_id}"}
    detail = {
        "id": rs_id,
        "name": f"rs-{rs_id}",
        "target": "branch",
        "enforcement": enforcement,
        "conditions": {"ref_name": {"include": include, "exclude": []}},
        "rules": rules,
    }
    return summary, detail


def _check_release_branches(
    monkeypatch: pytest.MonkeyPatch,
    *rulesets: tuple[dict[str, Any], dict[str, Any]],
    branch_pages: Sequence[Sequence[str]] = (("main", "dev", _RELEASE_BRANCH),),
) -> release_readiness.CheckResult:
    """Run the check against ``rulesets`` on a repository whose branches are
    ``branch_pages``; by default a release branch exists, so a ruleset is due."""
    routes = {
        **_ruleset_routes(
            "o",
            "r",
            list_payload=[summary for summary, _ in rulesets],
            detail_payloads={summary["id"]: detail for summary, detail in rulesets},
        ),
        **_branch_list_routes("o", "r", branch_pages),
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    return release_readiness.check_release_branch_protection("o", "r", "release/**")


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


def test_release_branch_check_fails_when_a_release_branch_exists_without_a_ruleset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_release_branches(monkeypatch)
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail
    assert _RELEASE_REF in result.detail


def test_release_branch_check_passes_when_a_release_branch_has_a_ruleset_requiring_pull_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_release_branches(
        monkeypatch,
        _branch_ruleset(5, include=["refs/heads/main"], rules=[{"type": "pull_request"}]),
        _branch_ruleset(
            6, include=[_RELEASE_REF], rules=[{"type": "deletion"}, {"type": "pull_request"}]
        ),
    )
    assert result.ok is True
    assert result.skipped is False
    assert _RELEASE_REF in result.detail
    assert _RELEASE_BRANCH in result.detail


def test_release_branch_check_reads_every_page_of_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A line listed past the first page still needs its ruleset."""
    first_page = [f"feat/topic-{number}" for number in range(100)]
    result = _check_release_branches(monkeypatch, branch_pages=(first_page, [_RELEASE_BRANCH]))
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ((1, "", "HTTP 403: Resource not accessible by integration"), "HTTP 403"),
        ((0, "not-json", ""), "not valid JSON"),
        ((0, json.dumps({"message": "Not Found"}), ""), "unexpected response shape"),
    ],
)
def test_release_branch_check_fails_when_the_branch_lookup_fails(
    monkeypatch: pytest.MonkeyPatch, response: tuple[int, str, str], expected: str
) -> None:
    """Cannot tell whether a line exists is not "no line exists": the check
    fails and says why, before it reads any ruleset."""
    routes = {_branches_path("o", "r", 1): response}
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r", "release/**")
    assert result.ok is False
    assert result.skipped is False
    assert expected in result.detail


def test_release_branch_check_fails_when_no_ruleset_covers_release_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_release_branches(
        monkeypatch,
        _branch_ruleset(5, include=["refs/heads/main"], rules=[{"type": "pull_request"}]),
    )
    assert result.ok is False
    assert _RELEASE_REF in result.detail


def test_release_branch_check_fails_when_the_covering_ruleset_allows_direct_pushes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ruleset that only stops deletion still lets a change land on the line
    without a pull request, so without CI."""
    result = _check_release_branches(
        monkeypatch,
        _branch_ruleset(6, include=[_RELEASE_REF], rules=[{"type": "deletion"}]),
    )
    assert result.ok is False
    assert "pull request" in result.detail


@pytest.mark.parametrize(
    "detail_answer",
    [(1, "", "HTTP 500: Server Error"), (0, "not json", ""), (0, json.dumps([]), "")],
    ids=["gh-fails", "not-json", "not-an-object"],
)
def test_release_branch_check_does_not_count_a_ruleset_whose_detail_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch, detail_answer: tuple[int, str, str]
) -> None:
    """Only a ruleset read in full can cover the line: one whose conditions
    could not be read may cover nothing, so the check fails rather than pass."""
    summary, _detail = _branch_ruleset(7, include=[_RELEASE_REF], rules=[{"type": "pull_request"}])
    routes = {
        **_ruleset_routes("o", "r", list_payload=[summary], detail_payloads={}),
        "repos/o/r/rulesets/7": detail_answer,
        **_branch_list_routes("o", "r", [("main", _RELEASE_BRANCH)]),
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    result = release_readiness.check_release_branch_protection("o", "r", "release/**")
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail


def test_release_branch_check_ignores_a_disabled_ruleset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_release_branches(
        monkeypatch,
        _branch_ruleset(
            6, include=[_RELEASE_REF], rules=[{"type": "pull_request"}], enforcement="evaluate"
        ),
    )
    assert result.ok is False


def test_release_branch_check_does_not_take_a_tag_ruleset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    summary, detail = _branch_ruleset(6, include=[_RELEASE_REF], rules=[{"type": "pull_request"}])
    summary = {**summary, "target": "tag"}
    result = _check_release_branches(monkeypatch, (summary, detail))
    assert result.ok is False


def _check_branches_against_pattern(
    monkeypatch: pytest.MonkeyPatch, pattern: str, branches: Sequence[str]
) -> release_readiness.CheckResult:
    routes = {
        **_ruleset_routes("o", "r", list_payload=[], detail_payloads={}),
        **_branch_list_routes("o", "r", [branches]),
    }
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    return release_readiness.check_release_branch_protection("o", "r", pattern)


def test_release_branch_check_errs_toward_a_ruleset_for_a_mid_pattern_wildcard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the literal prefix before the first wildcard is matched, so a
    branch the full pattern may not cover still requires the ruleset."""
    result = _check_branches_against_pattern(monkeypatch, "release/*/x", ["main", _RELEASE_BRANCH])
    assert result.ok is False
    assert _RELEASE_BRANCH in result.detail


def test_release_branch_check_matches_a_pattern_without_wildcards_exactly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _check_branches_against_pattern(monkeypatch, "release/0.17", ["main", _RELEASE_BRANCH])
    assert result.ok is True
    assert "no release branch exists yet" in result.detail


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
                {"id": 100, "target": "branch", "enforcement": "active",
                 "name": "Protect support lines"},
            ]),
            "",
        ),
        f"repos/{owner}/{repo}/rulesets/100": (
            0,
            json.dumps({
                "id": 100,
                "name": "Protect support lines",
                "conditions": {
                    "ref_name": {"include": ["refs/heads/release/**"], "exclude": []}
                },
                "rules": [{"type": "pull_request"}],
            }),
            "",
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
    del routes["repos/o/r/rulesets/100"]
    routes["repos/o/r/rulesets"] = (
        0,
        json.dumps([{"id": 99, "target": "tag", "enforcement": "active", "name": "Protect v* release tags"}]),
        "",
    )
    monkeypatch.setattr(release_readiness, "_gh_api", _routed_gh_stub(routes))
    rc = release_readiness.main(["--owner", "o", "--repo", "r"])
    assert rc == 1
    assert "refs/heads/release/**" in capsys.readouterr().out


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
