# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Commit-landing corpus (#670): the wire of a guarded ``/hooks/pre-edit``,
pinned.

A compare-and-swap win is recorded before its client writes the bytes. A
pre-edit that sends ``"on_commit_landing": "refuse"`` on a strict path is
answered ``{"ok": false, "reason": "commit_landing", ...}`` while another
session's win is still landing. The Python coordinator serves this; the Node
coordinator ignores the key. Rows live in ``fixtures/commit_landing/``.

What the rows cover:

- **A refusal** after a ``/hooks/post-edit-cas`` win and after a
  ``/basis/commit`` win, each with the countdown ignored.
- **Three admits**: the committer's own guarded pre-edit, a guarded pre-edit
  after a plain commit moved the version, and a value other than ``refuse``.
- **A control** with no key, run on both backends: the window changes nothing
  for a request that did not ask.

Not a corpus row, by a written decision: the admit after the bytes land. The
harness cannot write a file between preflight requests, so the volume tests
pin it.

Marked ``protocol_corpus`` -- opt-in via ``pytest -m protocol_corpus``."""

from __future__ import annotations

from pathlib import Path

import pytest

from ccs.core.exceptions import COMMIT_LANDING_REASON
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

_FIXTURE_DIR = "commit_landing"
_EXPECTED_FIXTURE_COUNT = 6

_REFUSAL_ROWS = (
    "commit-landing-compare-and-swap-win-refuses-a-peers-guarded-pre-edit",
    "commit-landing-basis-commit-win-refuses-a-peers-guarded-pre-edit",
)
_ADMIT_ROWS = (
    "commit-landing-the-committers-own-guarded-pre-edit-is-admitted",
    "commit-landing-a-moved-version-lifts-the-window-so-a-guarded-pre-edit-is-admitted",
    "commit-landing-a-garbage-value-is-an-ordinary-admit",
)
_CONTROL_ROW = "commit-landing-without-the-key-a-window-does-not-refuse"

_NODE_DIST_PATH = resolve_node_dist_path()
_NODE_DIST_UNRESOLVED = (
    "The control row needs a REAL answer from the sibling coordinator, and this row got none: "
    "the plugin dist could not be resolved. Failing rather than xfailing is deliberate, since "
    "an xfail records that nobody asked. Build the plugin checkout (npm ci && npm run build) "
    "or set AGENT_COHERENCE_PLUGIN_DIST_PATH to the absolute dist/coordinator.js path."
)


def _fixtures() -> list[Fixture]:
    return load_fixtures(_FIXTURE_DIR)


def _by_name() -> dict[str, Fixture]:
    return {f.name: f for f in _fixtures()}


_ROWS = [(f, b) for f in _fixtures() for b in f.backends]


@pytest.mark.parametrize("row", _ROWS, ids=[f"{f.name}[{b}]" for f, b in _ROWS])
def test_commit_landing_fixture_response_matches_expected(
    row: tuple[Fixture, str], tmp_path: Path
) -> None:
    """The FULL response body is the assertion, after normalization on both
    sides: a renamed reason, a dropped key or a changed committed version
    fails here, as does a window that stops refusing or starts refusing a
    request that did not ask."""
    fixture, backend = row
    if backend == BACKEND_NODE and _NODE_DIST_PATH is None:
        pytest.fail(f"{fixture.name}: {_NODE_DIST_UNRESOLVED}")
    status, body = run_scenario(
        fixture=fixture, backend_id=backend, workspace=tmp_path,
        node_dist_path=_NODE_DIST_PATH,
    )
    expected = normalize_response(
        fixture.expected["body"],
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
    """A misspelled, moved or emptied directory loads as ``[]`` and a
    parametrize over nothing reports green; the frozen count makes it red.
    Adding or removing a row is a deliberate edit of this literal."""
    fixtures = _fixtures()
    assert len(fixtures) == _EXPECTED_FIXTURE_COUNT, (
        f"Expected exactly {_EXPECTED_FIXTURE_COUNT} fixtures in "
        f"tests/protocol_corpus/fixtures/{_FIXTURE_DIR}/, found {len(fixtures)}. Adding or "
        f"removing one is a deliberate change to the pinned wire -- update this literal "
        f"in the same diff."
    )
    assert len({f.name for f in fixtures}) == len(fixtures), "fixture names must be unique"
    named = set(_REFUSAL_ROWS) | set(_ADMIT_ROWS) | {_CONTROL_ROW}
    assert named == set(_by_name()), "every row is named by exactly one role"


def test_the_rows_pin_the_refusal_the_admits_and_the_control() -> None:
    """Each role has its row and the row says what the role needs: a refusal
    carries the code's own reason and the committed version, an admit never
    does, the guarded rows send the key, the control sends none, and only the
    control runs on Node."""
    by_name = _by_name()
    for name in _REFUSAL_ROWS:
        fixture = by_name[name]
        body = fixture.expected["body"]
        assert body["reason"] == COMMIT_LANDING_REASON and body["ok"] is False, name
        assert body["committed_version"] == 2, name
        assert fixture.ignore_keys == frozenset({"expires_in_sec"}), name
        assert fixture.request["body"]["on_commit_landing"] == "refuse", name
    for name in _ADMIT_ROWS:
        body = by_name[name].expected["body"]
        assert body["ok"] is True and "reason" not in body, name
    assert by_name[_ADMIT_ROWS[-1]].request["body"]["on_commit_landing"] not in (None, "refuse")

    control = by_name[_CONTROL_ROW]
    assert "on_commit_landing" not in control.request["body"]
    assert set(control.backends) == {BACKEND_PYTHON, BACKEND_NODE}
    for fixture in _fixtures():
        if fixture.name != _CONTROL_ROW:
            assert fixture.backends == (BACKEND_PYTHON,), fixture.name
            assert "Node coordinator ignores the key" in fixture.description, fixture.name
