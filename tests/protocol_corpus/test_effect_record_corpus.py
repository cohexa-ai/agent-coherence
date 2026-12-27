# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Effect-outcome record corpus: the wire of ``/hooks/effect-begin``,
``/hooks/effect-settle`` and ``/hooks/effect-record``, pinned.

A caller begins a key before an irreversible effect runs, settles it with the
outcome it reconciled, and reads the record back. The routes are served by the
Python coordinator only. Python rows record its full answers from fixtures under
``fixtures/effect_record/``; three node-only rows record that the sibling Node
coordinator answers each route 404.

What the rows cover, and how this module keeps them covering it:

- **Every reason the routes can answer** has a named row
  (:data:`_REASON_ROWS`) or a named exclusion with where it is pinned
  (:data:`_EXCLUDED_REASONS`), keyed on the code's own
  :data:`~ccs.core.exceptions.EFFECT_REASONS`.
- **Every route** is the main request of at least one Python row.
- **Who owns and who settled a record** is pinned verbatim, and each pinned
  identity is checked here against the identity the routes derive from the
  session the row names, so a typed constant cannot drift from the rule.
- **Whether a reconciler is named** is pinned on ``/status``: true here, false
  on the empty-workspace row ``warn_mode/08``, never the identity itself.

Not pinned here, each a written decision rather than a gap: the answers a begin
or settle gives when it cannot confirm a write, and the read's degraded answer
(the harness has no seam to stall a registry past the handler deadline; the
HTTP route tests stall one); that a refused request stores nothing beyond what
a read-back shows (the HTTP route tests read the registry); and the two record
timestamps' values, which depend on the run and are ignored here (the HTTP
route tests pin their types).

A Node row that cannot run FAILS rather than xfails: an asymmetry row that
never ran reports green while checking nothing.

Marked ``protocol_corpus`` -- opt-in via ``pytest -m protocol_corpus``."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterator

import pytest

from ccs.adapters.claude_code.coordinator_server import caller_principal_identity
from ccs.core.exceptions import EFFECT_REASONS
from tests.protocol_corpus.harness import (
    BACKEND_NODE,
    BACKEND_PYTHON,
    Fixture,
    load_fixtures,
    normalize_response,
    resolve_node_dist_path,
    run_scenario,
)

pytestmark = pytest.mark.protocol_corpus

_FIXTURE_DIR = "effect_record"
_EXPECTED_FIXTURE_COUNT = 24

# Frozen duplicate of the code's vocabulary: a set derived from the code would
# move its own goalposts. Its cardinality is pinned separately so a same-size
# add and remove cannot slip past set equality.
_EXPECTED_REASONS: frozenset[str] = frozenset({
    "effect_outcome_unknown",
    "effect_already_confirmed",
    "effect_key_rejected",
    "effect_payload_mismatch",
    "effect_basis_stale",
    "effect_not_found",
    "effect_not_owner",
    "effect_reconciler_only",
    "effect_already_settled",
    "effect_input_invalid",
    "effect_record_unsupported",
})
_EXPECTED_REASON_COUNT = 11

# The row that pins each reason the harness can reach: the reason is on its
# main answer. A reason may appear in other rows too; this is the one whose
# removal must turn the coverage test red.
_REASON_ROWS: dict[str, str] = {
    "effect_outcome_unknown": "effect-record-second-begin-answers-outcome-unknown",
    "effect_already_confirmed": "effect-record-begin-after-confirm-answers-already-confirmed",
    "effect_key_rejected": "effect-record-begin-after-reject-answers-key-rejected",
    "effect_payload_mismatch": "effect-record-begin-with-another-payload-after-settle-is-a-mismatch",
    "effect_basis_stale": "effect-record-begin-on-a-stale-basis-names-the-member-as-sent",
    "effect_not_found": "effect-record-settle-of-a-key-never-begun-is-not-found",
    "effect_not_owner": "effect-record-another-session-cannot-settle-the-key",
    "effect_reconciler_only": "effect-record-named-reconciler-refuses-the-owners-settle",
    "effect_already_settled": "effect-record-second-settle-answers-already-settled",
    "effect_input_invalid": "effect-record-begin-without-a-key-is-refused-400",
}

# Reasons no row can drive, each with where it IS pinned. The coverage test
# requires this and _REASON_ROWS to partition EFFECT_REASONS exactly.
_EXCLUDED_REASONS: dict[str, str] = {
    # Only a registry that keeps no effect records answers it, and every
    # coordinator the harness starts keeps them. Pinned by the unsupported
    # registry test in tests/test_effect_record_http.py.
    "effect_record_unsupported": "a registry without effect records, which the harness never starts",
}

_BEGIN_ROUTE = "/hooks/effect-begin"
_SETTLE_ROUTE = "/hooks/effect-settle"
_RECORD_ROUTE = "/hooks/effect-record"
_ROUTES = frozenset({_BEGIN_ROUTE, _SETTLE_ROUTE, _RECORD_ROUTE})

# Rows by the behavior they pin that the reason map does not cover.
_ROWS_BY_ROLE: dict[str, str] = {
    "admitted begin": "effect-record-begin-admitted-records-the-key-unknown",
    "read-back after a stale begin": "effect-record-refused-stale-begin-leaves-no-record",
    "owner settles confirmed": "effect-record-owner-settles-confirmed",
    "owner settles rejected": "effect-record-owner-settles-rejected",
    "reconciler settles": "effect-record-named-reconciler-settles-the-key",
    "record present": "effect-record-record-answers-the-stored-record",
    "record absent": "effect-record-record-of-an-unknown-key-is-not-found",
    "begin without a payload digest": "effect-record-begin-without-a-payload-digest-is-refused-400",
    "begin without a basis": "effect-record-begin-without-a-basis-is-refused-400",
    "begin without a principal": "effect-record-begin-without-a-principal-is-refused",
    "status names a reconciler": "effect-record-status-says-a-reconciler-is-named-never-which",
}

_NODE_ROWS: dict[str, str] = {
    _BEGIN_ROUTE: "effect-record-node-begin-route-does-not-exist-404",
    _SETTLE_ROUTE: "effect-record-node-settle-route-does-not-exist-404",
    _RECORD_ROUTE: "effect-record-node-record-route-does-not-exist-404",
}

#: The row that pins the reconciler flag false, in the warn-mode corpus.
_FLAG_FALSE_ROW = ("warn_mode", "status-default-tier-empty-workspace")
_RECONCILER_FILE = ".coherence/effect-reconciler.json"
_TIMESTAMPS = frozenset({"begun_at", "settled_at"})

_NODE_DIST_PATH = resolve_node_dist_path()
_NODE_DIST_UNRESOLVED = (
    "The Node asymmetry rows need a REAL answer from the sibling coordinator, and this row got none: "
    "the plugin dist could not be resolved. Failing rather than xfailing is "
    "deliberate -- the claim under test is that the Node backend answers 404 for "
    "the effect-record routes, and an xfail records that nobody asked. Build the "
    "plugin checkout (npm ci && npm run build) or set "
    "AGENT_COHERENCE_PLUGIN_DIST_PATH to the absolute dist/coordinator.js path."
)


def _fixtures() -> list[Fixture]:
    return load_fixtures(_FIXTURE_DIR)


def _by_name() -> dict[str, Fixture]:
    return {f.name: f for f in _fixtures()}


def _rows() -> list[tuple[Fixture, str]]:
    return [(f, b) for f in _fixtures() for b in f.backends]


_ROWS = _rows()


def _values(tree: Any, key: str) -> Iterator[Any]:
    """Every value stored under ``key`` anywhere in a JSON tree."""
    if isinstance(tree, dict):
        for k, v in tree.items():
            if k == key:
                yield v
            yield from _values(v, key)
    elif isinstance(tree, list):
        for item in tree:
            yield from _values(item, key)


def _body(fixture: Fixture) -> Any:
    return fixture.expected["body"]


def _sessions_by_principal(fixture: Fixture) -> dict[str, str]:
    """Each principal header value a row sends, mapped to the session its
    claim named."""
    return {
        f"${{{name}}}": request["body"]["session_id"]
        for request in fixture.setup.get("preflight_requests") or []
        if request["path"] == "/principal/claim"
        for name in request["capture"]
    }


def _caller_identity(fixture: Fixture, request: dict) -> str:
    """The identity the routes derive for ``request``: its session's, checked
    to be the session whose principal it presents."""
    session = request["body"]["session_id"]
    presented = request["headers"]["Coherence-Caller-Principal"]
    assert _sessions_by_principal(fixture)[presented] == session, (
        f"{fixture.name}: a request presents another session's principal")
    return str(caller_principal_identity(session))


def _begin_request(fixture: Fixture) -> dict:
    """The request that began the key the row's answer carries: a setup
    begin, or the main request when the row begins it."""
    begins = [r for r in fixture.setup.get("preflight_requests") or [] if r["path"] == _BEGIN_ROUTE]
    return begins[0] if begins else fixture.request


def _settle_request(fixture: Fixture) -> dict:
    """The settle the answer's record carries: the first one, in setup when
    the row settles twice."""
    settles = [r for r in fixture.setup.get("preflight_requests") or [] if r["path"] == _SETTLE_ROUTE]
    return settles[0] if settles else fixture.request


@pytest.mark.parametrize("row", _ROWS, ids=[f"{f.name}[{b}]" for f, b in _ROWS])
def test_effect_record_fixture_response_matches_expected(
    row: tuple[Fixture, str], tmp_path: Path
) -> None:
    """The FULL response body is the assertion, after normalization on both
    sides. A renamed reason, a dropped or added key, a changed state, owner,
    settler or stale member all fail here; on Node, a route that stopped
    answering 404 fails here."""
    fixture, backend = row
    if backend == BACKEND_NODE and _NODE_DIST_PATH is None:
        pytest.fail(f"{fixture.name}: {_NODE_DIST_UNRESOLVED}")
    status, body = run_scenario(
        fixture=fixture, backend_id=backend, workspace=tmp_path,
        node_dist_path=_NODE_DIST_PATH,
    )
    expected = normalize_response(
        _body(fixture),
        ignore_keys=fixture.ignore_keys,
        optional_keys=fixture.optional_keys,
        preserve_identity=fixture.preserve_identity,
    )
    assert status == fixture.expected["status"], (
        f"{fixture.name}[{backend}]: status mismatch -- expected "
        f"{fixture.expected['status']}, got {status}\nbody={body!r}"
    )
    assert body == expected, (
        f"{fixture.name}[{backend}]: body mismatch\nexpected={expected!r}\nactual=  {body!r}"
    )


def test_fixture_directory_is_actually_loaded() -> None:
    """A misspelled, moved or emptied fixture directory loads as ``[]`` and a
    parametrize over nothing reports green; the frozen count makes it red, and
    adding or removing a row is a deliberate edit of this literal."""
    fixtures = _fixtures()
    assert len(fixtures) == _EXPECTED_FIXTURE_COUNT, (
        f"Expected exactly {_EXPECTED_FIXTURE_COUNT} fixtures in "
        f"tests/protocol_corpus/fixtures/{_FIXTURE_DIR}/, found {len(fixtures)}. Adding or "
        f"removing one is a deliberate change to the pinned effect-record wire -- update "
        f"this literal in the same diff."
    )
    assert len({f.name for f in fixtures}) == len(fixtures), "fixture names must be unique"
    assert len(_ROWS) == len(fixtures), "every effect-record fixture runs on exactly one backend"


def test_every_reason_has_its_row_or_a_named_exclusion() -> None:
    """Every effect reason is pinned by a named row, on that row's main
    answer, or excluded by name with where it is pinned instead, never
    silently. Keyed on the code's own set: the frozen duplicate must equal it,
    and the rows and exclusions must partition it exactly."""
    assert _EXPECTED_REASONS == EFFECT_REASONS, (
        f"the effect vocabulary drifted: only in code "
        f"{sorted(EFFECT_REASONS - _EXPECTED_REASONS)}, only here "
        f"{sorted(_EXPECTED_REASONS - EFFECT_REASONS)}"
    )
    assert len(EFFECT_REASONS) == _EXPECTED_REASON_COUNT

    rows, excluded = set(_REASON_ROWS), set(_EXCLUDED_REASONS)
    assert not rows & excluded, f"a reason is both pinned and excluded: {sorted(rows & excluded)}"
    assert rows | excluded == EFFECT_REASONS, (
        f"reasons with neither a row nor a named exclusion: "
        f"{sorted(EFFECT_REASONS - rows - excluded)}; unknown names: "
        f"{sorted((rows | excluded) - EFFECT_REASONS)}"
    )
    assert excluded == {"effect_record_unsupported"}, (
        "the only exclusion is the unsupported registry; any other is a new "
        "decision and needs its reason written into _EXCLUDED_REASONS"
    )

    by_name = _by_name()
    for reason, name in _REASON_ROWS.items():
        assert name in by_name, f"no row pins {reason!r}: {name!r} is missing"
        fixture = by_name[name]
        assert fixture.backends == (BACKEND_PYTHON,), name
        assert _body(fixture).get("reason") == reason, (
            f"{name} is the {reason!r} row but its main answer does not carry it: "
            f"{_body(fixture)!r}"
        )


def test_each_route_is_the_main_request_of_a_python_row() -> None:
    """A route no Python row sends to is a route whose answers nobody pins."""
    python_paths = {
        f.request["path"] for f in _fixtures() if f.backends == (BACKEND_PYTHON,)
    }
    assert _ROUTES <= python_paths


def test_the_named_rows_exist_with_the_shape_each_pins() -> None:
    """Each behavior the reason map does not cover has its named row, and the
    row drives the request and answer the behavior needs."""
    by_name = _by_name()
    for role, name in _ROWS_BY_ROLE.items():
        assert name in by_name, f"no row pins {role!r}: {name!r} is missing"
        assert by_name[name].backends == (BACKEND_PYTHON,), name

    admitted = _body(by_name[_ROWS_BY_ROLE["admitted begin"]])
    assert set(admitted) == {"ok", "record", "durable"}
    assert admitted["ok"] is True and admitted["durable"] is True
    assert admitted["record"]["state"] == "unknown"

    stale = by_name[_REASON_ROWS["effect_basis_stale"]]
    assert _body(stale)["record"] is None
    sent = stale.request["body"]["basis"]
    assert [m["path"] for m in _body(stale)["stale_members"]] == [m["path"] for m in sent], (
        "a stale member comes back as the caller spelled it"
    )
    assert sent[0]["path"] != "plan.md", "the stale row must send a spelling the store does not use"

    read_back = by_name[_ROWS_BY_ROLE["read-back after a stale begin"]]
    (stale_begin,) = [r for r in read_back.setup["preflight_requests"] if r["path"] == _BEGIN_ROUTE]
    assert read_back.request["path"] == _RECORD_ROUTE
    assert read_back.request["body"]["key"] == stale_begin["body"]["key"]
    assert _body(read_back) == {"ok": False, "reason": "effect_not_found", "record": None}

    for role in ("begin without a payload digest", "begin without a basis"):
        fixture = by_name[_ROWS_BY_ROLE[role]]
        assert fixture.expected["status"] == 400, role
        assert _body(fixture)["reason"] == "effect_input_invalid"
        assert _body(fixture)["input"] not in fixture.request["body"], role

    for role, state in (("owner settles confirmed", "confirmed"), ("owner settles rejected", "rejected")):
        assert _body(by_name[_ROWS_BY_ROLE[role]])["record"]["state"] == state, role

    absent = by_name[_ROWS_BY_ROLE["begin without a principal"]]
    assert "headers" not in absent.request and "preflight_requests" not in absent.setup, (
        "the absent-principal row names a session nobody claimed and sends no header"
    )
    assert absent.expected["status"] == 400
    assert _body(absent)["reason"] == "caller_principal_absent"


def test_each_pinned_owner_and_settler_is_the_identity_the_routes_derive() -> None:
    """A row pins ``owner`` and ``settled_by`` verbatim. Each must be the
    identity of the session that began or settled the key, derived here as the
    routes derive it: a typed constant that drifted from the rule (a subagent
    folded in, a raw session id) fails here rather than pinning the drift."""
    checked = 0
    for fixture in _fixtures():
        records = [r for r in _values(_body(fixture), "record") if r is not None]
        for record in records:
            assert "owner" in fixture.preserve_identity, fixture.name
            assert record["owner"] == _caller_identity(fixture, _begin_request(fixture)), fixture.name
            if record["settled_by"] is not None:
                assert "settled_by" in fixture.preserve_identity, fixture.name
                expected = _caller_identity(fixture, _settle_request(fixture))
                assert record["settled_by"] == expected, fixture.name
            checked += 1
    assert checked >= 10, f"only {checked} rows carry a record: the identity check sees too little"


def test_the_reconciler_rows_name_the_identity_that_settles() -> None:
    """Both reconciler rows write the file; the refused row settles as the
    owner, the admitted row as the session whose identity the file names."""
    by_name = _by_name()
    refused = by_name[_REASON_ROWS["effect_reconciler_only"]]
    settled = by_name[_ROWS_BY_ROLE["reconciler settles"]]
    for fixture in (refused, settled):
        named = json.loads(fixture.setup["files"][_RECONCILER_FILE])
        assert named == {"format": 1, "reconciler": named["reconciler"]}, fixture.name
    named = json.loads(settled.setup["files"][_RECONCILER_FILE])["reconciler"]
    assert _caller_identity(settled, settled.request) == named
    assert _caller_identity(refused, refused.request) != named
    assert _caller_identity(refused, refused.request) == _body(refused)["record"]["owner"]
    assert _body(settled)["record"]["settled_by"] == named != _body(settled)["record"]["owner"]


def test_status_says_whether_a_reconciler_is_named_and_never_which() -> None:
    """The flag is true on this corpus's row and false on the empty-workspace
    row of the warn-mode corpus, whose body is otherwise the same; neither
    carries the identity anywhere."""
    by_name = _by_name()
    named_row = by_name[_ROWS_BY_ROLE["status names a reconciler"]]
    identity = json.loads(named_row.setup["files"][_RECONCILER_FILE])["reconciler"]
    (unnamed_row,) = [f for f in load_fixtures(_FLAG_FALSE_ROW[0]) if f.name == _FLAG_FALSE_ROW[1]]

    assert named_row.request == {"method": "GET", "path": "/status"} == unnamed_row.request
    assert _body(named_row) == {**_body(unnamed_row), "effect_reconciler_named": True}
    assert _body(unnamed_row)["effect_reconciler_named"] is False
    assert named_row.ignore_keys == unnamed_row.ignore_keys
    assert identity not in json.dumps(_body(named_row))
    assert _RECONCILER_FILE not in (unnamed_row.setup.get("files") or {})


def test_no_row_expects_a_body_the_harness_cannot_drive() -> None:
    """The documented-unreachable twin: honest limits, stated as assertions.

    The harness cannot hold the registry lock past the handler deadline, so
    the unconfirmed begin and settle and the degraded read have no row; the
    HTTP route tests pin them. If a row ever expects one, this goes red:
    rewrite it to assert that body's shape instead of its absence."""
    for fixture in _fixtures():
        body = _body(fixture)
        reasons = set(_values(body, "reason"))
        assert not reasons & set(_EXCLUDED_REASONS), fixture.name
        assert "commit_unconfirmed" not in reasons, fixture.name
        assert not list(_values(body, "held_by")), fixture.name
        if fixture.request["path"] in _ROUTES:
            assert not list(_values(body, "degraded")), fixture.name


def test_only_the_timestamps_are_ignored_on_the_effect_routes() -> None:
    """Each ``ignore_keys`` entry is a hole in the catch surface. On the
    effect routes the only one is the pair of record timestamps, whose values
    depend on the run, and only on rows whose answer carries a record. The
    status row ignores exactly what the empty-workspace row it mirrors does."""
    for fixture in _fixtures():
        assert not fixture.optional_keys, fixture.name
        if fixture.request["path"] not in _ROUTES:
            continue
        has_record = any(r is not None for r in _values(_body(fixture), "record"))
        assert fixture.ignore_keys == (_TIMESTAMPS if has_record else frozenset()), fixture.name


def test_the_node_rows_cannot_be_satisfied_by_a_skip() -> None:
    """The Node asymmetry, asserted directly: the plugin dist resolves, and
    exactly the named node-only rows exist, each sent with the harness's valid
    bearer (Node rejects auth before routing, so a bad one answers 401 and says
    nothing about which routes exist). Every other row is Python-only."""
    assert _NODE_DIST_PATH is not None, _NODE_DIST_UNRESOLVED
    assert _NODE_DIST_PATH.exists(), f"resolved dist path does not exist: {_NODE_DIST_PATH}"

    by_name = _by_name()
    node_rows = [f for f in _fixtures() if BACKEND_NODE in f.backends]
    assert {f.name for f in node_rows} == set(_NODE_ROWS.values())
    for route in _ROUTES:
        fixture = by_name[_NODE_ROWS[route]]
        assert fixture.request["path"] == route
        assert fixture.expected == {"status": 404, "body": {"error": "not found"}}, fixture.name
    for fixture in node_rows:
        assert fixture.backends == (BACKEND_NODE,), fixture.name
        assert "headers" not in fixture.request, fixture.name
    python_rows = [f for f in _fixtures() if f not in node_rows]
    assert all(f.backends == (BACKEND_PYTHON,) for f in python_rows)
