# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record over HTTP: ``/hooks/effect-begin``,
``/hooks/effect-settle`` and ``/hooks/effect-record`` on a served coordinator.

A caller begins a key before an irreversible effect runs, settles it with the
outcome it reconciled after, and reads the record back. These tests drive the
routes through a real server: the answers for every service outcome, the
strict schema (a 400 that names the field and never repeats its value), the
basis paths resolved through the request door, the body cap, the migration
drain, the principal posture and every answer the coordinator gives when it
cannot confirm a write. The service and the stores are tested in
``tests/test_effect_records.py``.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import (
    _ENDPOINT_COUNTER_NAMES,
    _MIGRATION_REJECTED_ROUTES,
    _ROUTES,
    EFFECT_BEGIN_MAX_BODY_BYTES,
    MAX_REQUEST_BODY_BYTES,
    CoordinatorHTTPServer,
    session_to_agent_id,
)
from ccs.core.exceptions import EffectInputInvalid, EffectRecordUnsupported
from tests.test_basis_gate_http import _read_file, _write
from tests.test_claude_code_coordinator_server import (
    _DEGRADE_DEADLINE_SEC,
    _GATE_ANSWER_BOUND_SEC,
    _PRINCIPAL_ABSENT_REFUSAL,
    _Background,
    _claimed,
    _Client,
    _explicit_claim,
    _HeldRegistryLock,
    _Session,
)
from tests.test_effect_records import _effect_row_count

_BEGIN = "/hooks/effect-begin"
_SETTLE = "/hooks/effect-settle"
_RECORD = "/hooks/effect-record"
_PATH = "plan.md"  # a default tracked pattern
_KEY = "keys/plan.md"  # a name, not a file: nothing on disk carries it
_PAYLOAD = hashlib.sha256(b"the payload").hexdigest()
_EVIDENCE = hashlib.sha256(b"the proof").hexdigest()

#: FROZEN duplicates of the answers the coordinator gives when it cannot
#: confirm a begin or settle, and when a read is cut short.
_UNCONFIRMED_BY_WATCHDOG = {
    "ok": False, "degraded": True, "reason": "commit_unconfirmed", "held_by": "watchdog_timeout",
}
_UNCONFIRMED_BY_A_RAISE = {
    "ok": False, "degraded": True, "reason": "commit_unconfirmed", "held_by": "handler_error",
}
_RECORD_DEGRADED = {"ok": False, "degraded": True}


@dataclass(frozen=True)
class _Desk:
    """A served coordinator over a workspace holding ``plan.md``."""

    coordinator: CoordinatorHTTPServer
    client: _Client

    def post(self, route: str, who: _Session, **fields: Any) -> tuple[int, dict]:
        body = {"session_id": who.sid, **fields}
        return self.client.post(route, body, principal=who.principal)

    def begin(self, who: _Session, key: str = "k", **fields: Any) -> tuple[int, dict]:
        fields.setdefault("payload_digest", _PAYLOAD)
        fields.setdefault("basis", [_member()])
        return self.post(_BEGIN, who, key=key, **fields)

    def settle(self, who: _Session, key: str = "k", **fields: Any) -> tuple[int, dict]:
        fields.setdefault("settled_as", "rejected")
        fields.setdefault("evidence_digest", _EVIDENCE)
        return self.post(_SETTLE, who, key=key, **fields)

    def record(self, who: _Session, key: str = "k") -> tuple[int, dict]:
        return self.post(_RECORD, who, key=key)

    def row_count(self) -> int:
        return _effect_row_count(self.coordinator.registry)


def _member(path: str = _PATH, version: int = 1, **fields: Any) -> dict:
    return {"path": path, "version": version, **fields}


@contextmanager
def _desk_at(root: Path, reconciler: uuid.UUID | None = None) -> Iterator[_Desk]:
    """Serve ``root`` with ``plan.md`` read at version 1 and, when
    ``reconciler`` is given, a reconciler file naming it."""
    coherence = root / ".coherence"
    coherence.mkdir(exist_ok=True)
    if reconciler is not None:
        (coherence / "effect-reconciler.json").write_text(
            json.dumps({"format": 1, "reconciler": str(reconciler)}))
    server = CoordinatorHTTPServer(root, port=0, instance_id="effect-record-http")
    server.serve_in_thread()
    try:
        secret = load_secret(server.coordinator_root)
        assert secret is not None
        desk = _Desk(server, _Client("127.0.0.1", server.port, secret))
        if not (root / _PATH).exists():
            _read_file(desk, _claimed(desk.client), _PATH, b"v1\n")
        yield desk
    finally:
        server.shutdown()


@pytest.fixture
def desk(tmp_path: Path) -> Iterator[_Desk]:
    with _desk_at(tmp_path) as served:
        yield served


def _wire_record(answer: dict) -> dict:
    record = answer["record"]
    assert isinstance(record, dict), answer
    return record


# ----------------------------------------------------------------------
# Begin
# ----------------------------------------------------------------------


def test_an_admitted_begin_answers_the_unknown_record_and_survives_a_restart(tmp_path: Path) -> None:
    """A fresh key is admitted: ``ok``, the record ``unknown`` and owned by the
    caller's session-level identity, and ``durable`` true on the file-backed
    store, whose reopened copy still holds the record."""
    with _desk_at(tmp_path) as first:
        worker = _claimed(first.client)
        status, answer = first.begin(worker, basis=[_member()])
        assert status == 200 and set(answer) == {"ok", "record", "durable"}, answer
        assert answer["ok"] is True and answer["durable"] is True
        record = _wire_record(answer)
        assert record["state"] == "unknown"
        assert record["owner"] == str(session_to_agent_id(worker.sid))
        assert record["payload_digest"] == _PAYLOAD
        assert record["basis"] == [_member(owner_generation=None, registration=None, name_kind="file")]
    with _desk_at(tmp_path) as second:
        reader = _claimed(second.client)
        status, reread = second.record(reader)
        assert status == 200 and reread == {"ok": True, "record": record}


@pytest.mark.parametrize(
    ("prior", "reason"),
    [
        (None, "effect_outcome_unknown"),
        ("confirmed", "effect_already_confirmed"),
        ("rejected", "effect_key_rejected"),
    ],
)
def test_a_begin_of_a_recorded_key_answers_by_its_record(
    desk: _Desk, prior: str | None, reason: str
) -> None:
    """A key already recorded answers by its record, whatever the basis: the
    refusal carries the stored record and no stale member, and stores no
    second row."""
    worker = _claimed(desk.client)
    assert desk.begin(worker)[1]["ok"] is True
    if prior is not None:
        assert desk.settle(worker, settled_as=prior)[1]["ok"] is True
    stored = desk.record(worker)[1]["record"]

    status, answer = desk.begin(worker)

    assert status == 200
    assert answer == {"ok": False, "reason": reason, "record": stored, "stale_members": []}
    assert desk.row_count() == 1


def test_another_payload_is_a_mismatch_only_once_the_key_is_settled(desk: _Desk) -> None:
    """While the record is unknown a begin with another payload is told the
    first attempt may have fired, not that it differs: a retry that
    re-derived its payload must not read as another effect."""
    worker = _claimed(desk.client)
    another = hashlib.sha256(b"another").hexdigest()
    assert desk.begin(worker)[1]["ok"] is True
    unknown = desk.record(worker)[1]["record"]
    assert desk.begin(worker, payload_digest=another)[1]["reason"] == "effect_outcome_unknown"
    settled = desk.settle(worker)[1]["record"]

    status, answer = desk.begin(worker, payload_digest=another)

    assert unknown["state"] == "unknown" and settled["state"] == "rejected"
    assert (status, answer) == (200, {
        "ok": False, "reason": "effect_payload_mismatch", "record": settled, "stale_members": [],
    })


def test_a_stale_basis_lists_every_stale_member_as_sent_and_stores_nothing(desk: _Desk) -> None:
    """Each stale member comes back as the caller spelled it, in request
    order, and the key stays fresh: no row is stored."""
    worker = _claimed(desk.client)
    _read_file(desk, worker, "spec.md", b"s1\n")
    _write(desk, _PATH, b"v2\n")
    sent = [_member("./plan.md"), _member("spec.md"), _member("task.md")]

    status, answer = desk.begin(worker, basis=sent)

    assert status == 200
    assert answer == {
        "ok": False, "reason": "effect_basis_stale", "record": None,
        "stale_members": [
            _member("./plan.md", owner_generation=None, registration=None, name_kind="file"),
            _member("task.md", owner_generation=None, registration=None, name_kind="file"),
        ],
    }
    assert desk.row_count() == 0


def test_a_member_spelled_another_way_resolves_to_the_row_it_names(desk: _Desk) -> None:
    """A member is looked up through the request door, as every path-taking
    route looks one up: a dot-slash spelling reaches ``plan.md``'s row, and the
    record stores the row's own name."""
    worker = _claimed(desk.client)

    status, answer = desk.begin(worker, basis=[_member("./plan.md")])

    assert status == 200 and answer["ok"] is True, answer
    assert [member["path"] for member in _wire_record(answer)["basis"]] == [_PATH]


def test_a_member_named_by_key_resolves_through_the_key_name(desk: _Desk) -> None:
    """A key names a row that is no file; a member of ``name_kind`` key is
    looked up as that row, under the registration its read reported."""
    worker = _claimed(desk.client)
    status, key_read = desk.client.post("/hooks/pre-read", {
        "session_id": worker.sid, "path": _KEY, "name_kind": "key", "want_registration": True,
        "content_hash": hashlib.sha256(b"key v1").hexdigest(),
    }, principal=worker.principal)
    assert status == 200 and key_read["version"] == 1, key_read
    member = _member(_KEY, registration=key_read["registration"], name_kind="key")

    status, answer = desk.begin(worker, basis=[member])

    assert status == 200 and answer["ok"] is True, answer
    assert _wire_record(answer)["basis"] == [{**member, "owner_generation": None}]


def test_a_member_the_coordinator_does_not_track_is_a_400_never_a_stale_refusal(desk: _Desk) -> None:
    """The begin's stale check treats every member as tracked, so a member of
    an untracked path would be refused stale on every retry."""
    worker = _claimed(desk.client)

    status, answer = desk.begin(worker, basis=[_member(), _member("notes.txt")])

    assert status == 400
    assert answer == {
        "error": "basis[1] names a path this coordinator does not track",
        "reason": "effect_input_invalid", "input": "basis",
    }
    assert desk.row_count() == 0


def test_two_begins_of_one_key_admit_exactly_one(desk: _Desk) -> None:
    """Racing begins of one key on one server: one is admitted, the other is
    told the outcome is unknown, and one row is stored."""
    first, second = _claimed(desk.client), _claimed(desk.client)
    barrier = threading.Barrier(2)
    answers: list[dict] = []

    def begin(who: _Session) -> None:
        barrier.wait(timeout=5.0)
        answers.append(desk.begin(who, key="raced")[1])

    threads = [threading.Thread(target=begin, args=(who,)) for who in (first, second)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert sorted(answer["ok"] for answer in answers) == [False, True], answers
    assert [a["reason"] for a in answers if not a["ok"]] == ["effect_outcome_unknown"]
    assert desk.row_count() == 1


def test_no_effect_route_registers_its_caller(desk: _Desk) -> None:
    """The effect routes never register a session: ``session-start`` reads the
    display-name map to decide whether a session was ever seen."""
    worker = _claimed(desk.client)
    before = sorted(desk.coordinator.agent_names_snapshot())

    desk.begin(worker, agent_id="sub-1")
    desk.settle(worker, agent_id="sub-1")
    desk.record(worker)

    assert sorted(desk.coordinator.agent_names_snapshot()) == before


# ----------------------------------------------------------------------
# Settle and record
# ----------------------------------------------------------------------


def test_the_owner_settles_its_key_once_and_another_identity_never(desk: _Desk) -> None:
    owner, other = _claimed(desk.client), _claimed(desk.client)
    assert desk.begin(owner)[1]["ok"] is True
    unknown = desk.record(owner)[1]["record"]

    assert desk.settle(other) == (200, {"ok": False, "reason": "effect_not_owner", "record": unknown})
    status, settled = desk.settle(owner, settled_as="confirmed")
    assert status == 200 and set(settled) == {"ok", "record"} and settled["ok"] is True
    record = settled["record"]
    assert record["state"] == "confirmed" and record["evidence_digest"] == _EVIDENCE
    assert record["settled_by"] == str(session_to_agent_id(owner.sid))
    assert desk.settle(owner) == (200, {"ok": False, "reason": "effect_already_settled", "record": record})


def test_a_settle_of_a_key_never_begun_is_not_found(desk: _Desk) -> None:
    owner = _claimed(desk.client)
    assert desk.settle(owner, key="never") == (
        200, {"ok": False, "reason": "effect_not_found", "record": None})


def test_a_begin_and_a_settle_from_two_subagents_of_one_session_settle_as_the_owner(desk: _Desk) -> None:
    """The owner is the session-level identity: a volume re-mints its
    subagent id on a reacquire, so folding it in would refuse the owner."""
    owner = _claimed(desk.client)
    assert desk.begin(owner, agent_id="attempt-1")[1]["ok"] is True

    status, answer = desk.settle(owner, agent_id="attempt-2")

    assert status == 200 and answer["ok"] is True, answer


def test_the_record_route_answers_the_record_or_not_found(desk: _Desk) -> None:
    worker = _claimed(desk.client)
    assert desk.record(worker, key="k") == (
        200, {"ok": False, "reason": "effect_not_found", "record": None})
    begun = desk.begin(worker)[1]["record"]
    assert desk.record(worker, key="k") == (200, {"ok": True, "record": begun})


def test_the_timestamps_are_numbers_and_settled_at_is_null_until_settled(desk: _Desk) -> None:
    worker = _claimed(desk.client)
    before = time.time()
    unknown = desk.begin(worker)[1]["record"]
    settled = desk.settle(worker)[1]["record"]

    assert isinstance(unknown["begun_at"], float) and unknown["begun_at"] >= before
    assert unknown["settled_at"] is None and unknown["settled_by"] is None
    assert isinstance(settled["settled_at"], float) and settled["settled_at"] >= unknown["begun_at"]
    assert settled["begun_at"] == unknown["begun_at"]


def test_while_a_reconciler_is_named_only_it_settles(tmp_path: Path) -> None:
    """With the file naming a reconciler, the identity that began the key is
    refused, and the reconciler settles it and is recorded as the settler."""
    reconciler_sid = str(uuid.uuid4())
    reconciler_identity = session_to_agent_id(reconciler_sid)
    with _desk_at(tmp_path, reconciler=reconciler_identity) as named:
        worker = _claimed(named.client)
        assert named.begin(worker)[1]["ok"] is True
        unknown = named.record(worker)[1]["record"]
        reconciler = _Session(reconciler_sid, _explicit_claim(named.client, reconciler_sid))

        assert named.settle(worker) == (
            200, {"ok": False, "reason": "effect_reconciler_only", "record": unknown})
        status, answer = named.settle(reconciler)

    assert status == 200 and answer["ok"] is True, answer
    assert answer["record"]["settled_by"] == str(reconciler_identity)
    assert answer["record"]["owner"] == str(session_to_agent_id(worker.sid))


def test_a_registry_that_keeps_no_effect_records_answers_unsupported(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unsupported() -> None:
        raise EffectRecordUnsupported("no effect records here")

    monkeypatch.setattr(desk.coordinator.service, "_effect_store", unsupported)
    worker = _claimed(desk.client)
    for answer in (desk.begin(worker), desk.settle(worker), desk.record(worker)):
        assert answer == (200, {"ok": False, "reason": "effect_record_unsupported"})


# ----------------------------------------------------------------------
# The strict schema
# ----------------------------------------------------------------------

_SECRET = "a-value-that-must-never-be-repeated"


def _begin_body(**changes: Any) -> dict:
    body: dict = {"key": "k", "payload_digest": _PAYLOAD, "basis": [_member()]}
    for name, value in changes.items():
        if value is _ABSENT:
            body.pop(name)
        else:
            body[name] = value
    return body


_ABSENT = object()

#: (route, body fields, the input the 400 names, its fixed text)
_REFUSED_INPUTS = [
    (_BEGIN, _begin_body(key=_ABSENT), "key", "missing key"),
    (_BEGIN, _begin_body(key=_SECRET * 20), "key",
     "an effect key must be a string of 1 to 255 UTF-8 bytes with no NUL"),
    (_BEGIN, _begin_body(key=7), "key",
     "an effect key must be a string of 1 to 255 UTF-8 bytes with no NUL"),
    (_BEGIN, _begin_body(payload_digest=_ABSENT), "payload_digest", "missing payload_digest"),
    (_BEGIN, _begin_body(payload_digest=_SECRET), "payload_digest",
     "payload_digest must be 64 lowercase hex characters (SHA-256)"),
    (_BEGIN, _begin_body(basis=_ABSENT), "basis", "missing basis"),
    (_BEGIN, _begin_body(basis=[]), "basis", "basis must be a list of 1 to 64 members"),
    (_BEGIN, _begin_body(basis=[_member()] * 65), "basis", "basis must be a list of 1 to 64 members"),
    (_BEGIN, _begin_body(basis=[_member(version=_SECRET)]), "basis",
     "basis[0] must be an object of path, version and, optionally, owner_generation, "
     "registration and name_kind: a path, a version of at least 1, a generation of at "
     "least 0 or null, a registration UUID or null, and file or key"),
    (_BEGIN, _begin_body(basis=[_member(owner_generation=-1)]), "basis", None),
    (_BEGIN, _begin_body(basis=[_member(registration=_SECRET)]), "basis", None),
    (_BEGIN, _begin_body(basis=[_member(name_kind=_SECRET)]), "basis", None),
    (_BEGIN, _begin_body(basis=[_member(content_hash=_PAYLOAD)]), "basis", None),
    (_BEGIN, _begin_body(basis=[{"path": _PATH}]), "basis", None),
    (_BEGIN, _begin_body(basis=[_member("/etc/" + _SECRET)]), "basis", None),
    (_BEGIN, _begin_body(basis=[_member(), _member("./plan.md")]), "basis",
     "basis[1] names a path, file or registration an earlier member names"),
    (_BEGIN, _begin_body(agent_id=_SECRET + "!"), "agent_id", "agent_id must be 1-64 chars of [A-Za-z0-9_-]"),
    (_BEGIN, _begin_body(idempotency_key=_SECRET), "idempotency_key", None),
    (_BEGIN, _begin_body(agentId="sub-1"), "agentId", None),
    (_SETTLE, {"key": "k", "evidence_digest": _EVIDENCE}, "settled_as", "missing settled_as"),
    (_SETTLE, {"key": "k", "settled_as": _SECRET, "evidence_digest": _EVIDENCE}, "settled_as",
     "settled_as must be 'confirmed' or 'rejected'"),
    (_SETTLE, {"key": "k", "settled_as": "rejected"}, "evidence_digest", "missing evidence_digest"),
    (_SETTLE, {"key": "k", "settled_as": "rejected", "evidence_digest": _SECRET}, "evidence_digest",
     "evidence_digest must be 64 lowercase hex characters (SHA-256)"),
    (_SETTLE, {"key": "k", "settled_as": "rejected", "evidence_digest": _EVIDENCE, "evidence": _SECRET},
     "evidence", None),
    (_RECORD, {}, "key", "missing key"),
    (_RECORD, {"key": "k", "payload_digest": _PAYLOAD}, "payload_digest", None),
]


@pytest.mark.parametrize(
    ("route", "fields", "input_name", "text"), _REFUSED_INPUTS,
    ids=lambda value: value if isinstance(value, str) and len(value) < 24 else None,
)
def test_a_refused_input_is_a_400_naming_the_field_never_its_value(
    desk: _Desk, route: str, fields: dict, input_name: str, text: str | None
) -> None:
    """A missing, malformed or unknown field answers 400 with the effect input
    reason and the field's name, stores nothing, and never repeats the value
    sent."""
    worker = _claimed(desk.client)

    status, answer = desk.post(route, worker, **fields)

    assert status == 400 and set(answer) == {"error", "reason", "input"}, answer
    assert answer["reason"] == "effect_input_invalid" and answer["input"] == input_name
    if text is not None:
        assert answer["error"] == text
    assert _SECRET not in json.dumps(answer)
    assert desk.row_count() == 0


def test_a_malformed_session_id_is_a_400_naming_it(desk: _Desk) -> None:
    status, answer = desk.client.post(_RECORD, {"session_id": "not-a-session", "key": "k"})
    assert (status, answer) == (400, {
        "error": "session_id must be a UUID (8-4-4-4-12 hex with hyphens)",
        "reason": "effect_input_invalid", "input": "session_id",
    })


def test_an_input_the_service_refuses_inside_the_work_is_the_routes_400(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refusal the service types after the route's own checks (two
    spellings the door resolved to one row) is the route's 400, named by the
    request's own field, never an internal error."""

    def refusing(*args: object, **kwargs: object) -> None:
        raise EffectInputInvalid("basis_members", "a basis names each path and each registration once")

    monkeypatch.setattr(desk.coordinator.service, "effect_begin", refusing)
    status, answer = desk.begin(_claimed(desk.client))
    assert (status, answer) == (400, {
        "error": "a basis names each path and each registration once",
        "reason": "effect_input_invalid", "input": "basis",
    })


# ----------------------------------------------------------------------
# Body cap, registration, counters and the migration drain
# ----------------------------------------------------------------------


def _largest_basis() -> list[dict]:
    """64 members, each path at the 1024-character bound in characters JSON
    escapes as surrogate pairs: the largest basis the service admits."""
    stem = "\U0001F600" * (1024 - len("00/") - len("/plan.md"))
    return [_member(f"{index:02d}/{stem}/plan.md") for index in range(64)]


def test_the_largest_basis_the_service_admits_is_served_not_refused_for_size(desk: _Desk) -> None:
    basis = _largest_basis()
    body = {"session_id": str(uuid.uuid4()), "key": "k", "payload_digest": _PAYLOAD, "basis": basis}
    assert MAX_REQUEST_BODY_BYTES < len(json.dumps(body)) < EFFECT_BEGIN_MAX_BODY_BYTES
    worker = _claimed(desk.client)

    status, answer = desk.begin(worker, basis=basis)

    assert status == 200 and answer["reason"] == "effect_basis_stale", answer
    assert [member["path"] for member in answer["stale_members"]] == [m["path"] for m in basis]


def _declared_length_answer(desk: _Desk, route: str, length: int) -> tuple[int, dict]:
    """The answer to a request on ``route`` whose header declares ``length``
    body bytes and that sends one: a cap applies to the header, so a refused
    body is never read."""
    secret = load_secret(desk.coordinator.coordinator_root)
    conn = http.client.HTTPConnection("127.0.0.1", desk.coordinator.port, timeout=5)
    try:
        conn.request("POST", route, body=b"x", headers={
            "Authorization": f"Bearer {secret}", "Host": "127.0.0.1",
            "Content-Type": "application/json", "Content-Length": str(length),
        })
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


def _body_of_exactly(cap: int) -> dict:
    """A request body that serializes to exactly ``cap`` bytes."""
    body = {"session_id": str(uuid.uuid4()), "key": "k", "padding": ""}
    body["padding"] = "x" * (cap - len(json.dumps(body).encode()))
    assert len(json.dumps(body).encode()) == cap
    return body


@pytest.mark.parametrize(
    ("route", "cap"), [(_BEGIN, EFFECT_BEGIN_MAX_BODY_BYTES), (_SETTLE, MAX_REQUEST_BODY_BYTES)],
)
def test_a_body_at_its_routes_cap_is_read_and_one_byte_more_is_refused(
    desk: _Desk, route: str, cap: int
) -> None:
    """The begin's cap is the larger one only the begin needs; the settle keeps
    the coordinator's default. At the cap the body is read (and refused for
    its unknown field); one byte over, the request is refused unread."""
    at_cap = desk.client.post(route, _body_of_exactly(cap))
    over = _declared_length_answer(desk, route, cap + 1)

    assert at_cap[0] == 400 and at_cap[1]["input"] == "padding", at_cap
    assert over == (413, {"error": f"request body exceeds {cap} bytes (Content-Length={cap + 1})"})


#: FROZEN duplicate: each route's attempt counter, and whether a migration
#: drain refuses it.
_EFFECT_ROUTES = {
    _BEGIN: ("effect_begin_total", True),
    _SETTLE: ("effect_settle_total", True),
    _RECORD: ("effect_record_total", False),
}


@pytest.mark.parametrize("route", sorted(_EFFECT_ROUTES))
def test_each_effect_route_is_counted_and_refused_draining_only_when_it_writes(
    desk: _Desk, route: str
) -> None:
    counter, refused_draining = _EFFECT_ROUTES[route]
    assert ("POST", route) in _ROUTES
    assert _ENDPOINT_COUNTER_NAMES[("POST", route)] == counter
    assert (("POST", route) in _MIGRATION_REJECTED_ROUTES) is refused_draining
    worker = _claimed(desk.client)
    before = desk.coordinator.endpoint_counters_snapshot()[counter]
    fields = {"key": "k"} if route == _RECORD else (
        _begin_body() if route == _BEGIN else {"key": "k", "settled_as": "rejected", "evidence_digest": _EVIDENCE})

    assert desk.post(route, worker, **fields)[0] == 200
    desk.coordinator._migration_draining = True
    try:
        status, answer = desk.post(route, worker, **fields)
    finally:
        desk.coordinator._migration_draining = False

    assert (status == 503) is refused_draining, (status, answer)
    assert desk.coordinator.endpoint_counters_snapshot()[counter] == before + (1 if refused_draining else 2)


# ----------------------------------------------------------------------
# The principal and the answers the coordinator cannot confirm
# ----------------------------------------------------------------------


@pytest.mark.parametrize("route", [_BEGIN, _SETTLE, _RECORD])
def test_an_absent_principal_is_refused_at_once_while_the_registry_is_held(
    desk: _Desk, route: str
) -> None:
    """Refused from the request alone: no binding read waits on the registry
    lock, whether the session was ever claimed or not."""
    body = {"session_id": str(uuid.uuid4()), **(_begin_body() if route == _BEGIN else {
        "key": "k", "settled_as": "rejected", "evidence_digest": _EVIDENCE} if route == _SETTLE else {"key": "k"})}
    with _HeldRegistryLock(desk.coordinator) as held:
        answer = _Background(desk.client, route, body, None)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    assert answered and answer.result() == (400, _PRINCIPAL_ABSENT_REFUSAL)


@pytest.mark.parametrize(
    ("route", "degraded"),
    [(_BEGIN, _UNCONFIRMED_BY_WATCHDOG), (_SETTLE, _UNCONFIRMED_BY_WATCHDOG), (_RECORD, _RECORD_DEGRADED)],
)
def test_work_that_cannot_take_the_registry_in_time_answers_a_non_ok_degraded_body(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, route: str, degraded: dict
) -> None:
    """A begin whose member lookups, or a settle or read whose store call,
    waits on the held registry lock answers within the watchdog, never
    ``ok: true``; the begin's late work aborts at the lock, so nothing lands."""
    import ccs.adapters.claude_code.coordinator_server as mod

    worker = _claimed(desk.client)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    fields = _begin_body() if route == _BEGIN else (
        {"key": "k", "settled_as": "rejected", "evidence_digest": _EVIDENCE} if route == _SETTLE else {"key": "k"})
    with _HeldRegistryLock(desk.coordinator) as held:
        answer = _Background(desk.client, route, {"session_id": worker.sid, **fields}, worker.principal)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()

    assert answered and answer.result() == (200, degraded)
    time.sleep(_DEGRADE_DEADLINE_SEC * 4)
    assert desk.row_count() == 0


@pytest.mark.parametrize(
    ("route", "envelope"),
    [(_BEGIN, _UNCONFIRMED_BY_A_RAISE), (_SETTLE, _UNCONFIRMED_BY_A_RAISE), (_RECORD, _RECORD_DEGRADED)],
)
def test_work_that_raises_answers_a_non_ok_body_never_an_internal_error(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, route: str, envelope: dict
) -> None:
    """A raise in the work, a Postgres store's retryable fault included, may
    follow a write that landed: the begin and settle answer that it is
    unconfirmed, and the read that it has no answer."""
    from ccs.core.exceptions import CasRetryable

    def raising(*args: object, **kwargs: object) -> None:
        raise CasRetryable(None, "40001")

    for verb in ("effect_begin", "effect_settle", "get_effect_record"):
        monkeypatch.setattr(desk.coordinator.service, verb, raising)
    worker = _claimed(desk.client)
    fields = _begin_body() if route == _BEGIN else (
        {"key": "k", "settled_as": "rejected", "evidence_digest": _EVIDENCE} if route == _SETTLE else {"key": "k"})

    assert desk.post(route, worker, **fields) == (200, envelope)
