# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``CoherentVolume.effect_begin``, ``effect_settle`` and ``get_effect_record``.

A Python caller records an external effect through a coordinator it does not
host: begin the key before the effect runs, settle it once the outcome is
known, and read the record back. These tests run real volumes against a real
coordinator serving in this process. A test scripts a coordinator answer only
to reach an answer the coordinator gives under a fault (a lost answer, an HTTP
5xx, a cut-short or unreadable body), and says so. What they pin is the client
side: each wire answer becomes its outcome type, an answer that may follow a
landed record is never read as one that did not, and nothing is retried.
"""

from __future__ import annotations

import copy
import hashlib
import io
import json
import os
import urllib.error
import warnings
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer, caller_principal_identity
from ccs.adapters.claude_code.lifecycle import LifecycleConfig
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli._coherence_client import CoordinatorUnavailable, resolve_endpoint, resolve_remote_endpoint
from ccs.core.basis import BasisMember, EffectBasisMember
from ccs.core.effect_wire import record_to_wire
from ccs.core.exceptions import (
    CALLER_PRINCIPAL_FOREIGN_REASON,
    CallerPrincipalRefused,
    CoherenceDegradedWarning,
    CoherenceError,
    CommitUnconfirmed,
    CoordinatorFailed,
    CoordinatorUnreachable,
    EffectInputInvalid,
    EffectRecordUnsupported,
)
from ccs.core.types import (
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectRecord,
    EffectSettled,
    EffectSettleRefused,
)
from tests.coordinator_helpers import answer_with_status, serve_in_process
from tests.pid_lock_helpers import write_coordinator_pid_file

_PLAN = "data/plan.md"
_KEY = "send-weekly-report"
_BEGIN = "/hooks/effect-begin"
_SETTLE = "/hooks/effect-settle"
_RECORD = "/hooks/effect-record"
_EFFECT_ROUTES = (_BEGIN, _SETTLE, _RECORD)
_MODES = pytest.mark.parametrize("mode", ["strict", "degrade"])
#: The identity of the reconciler session the coordinator names, as the
#: identity command derives it.
_RECONCILER = str(caller_principal_identity("cccccccc-cccc-4ccc-8ccc-cccccccccccc"))


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


_PAYLOAD = _sha("the weekly report")
_OTHER_PAYLOAD = _sha("another report")
_EVIDENCE = _sha("the mail server's receipt")

# FROZEN duplicates of what the volume says, so a reworded text is a decision.
_BEGIN_UNCONFIRMED = (
    "the effect begin could not be confirmed: the coordinator may have recorded "
    "the key, so whether it is recorded is unknown. Do not run the effect on this "
    "answer. Begin again with the same key. If the key is recorded, that begin "
    "answers its record, effect_outcome_unknown for a record still unknown, and the "
    "record cannot tell this begin from an earlier begin of the key that may have "
    "run the effect: that answer never means the effect did not run."
)
_SETTLE_UNCONFIRMED = (
    "the effect settle could not be confirmed: the coordinator may have recorded the "
    "outcome, so whether it did is unknown. Do not run the effect under this key any "
    "more, whatever its record shows later: this settle may still land. Only once the "
    "effect's latest key is settled rejected may you begin its next retry key: its first "
    "key plus /2 for the first retry, then /3 in its place. One case differs: when the "
    "begin of that rejected key answered durable=False, begin the effect's first key "
    "instead, on a store that keeps its records. Read the key's record before settling "
    "again: a key already settled refuses a second settle."
)
_RECORD_UNREAD = (
    "the effect record could not be read: the coordinator gave no record this client "
    "can read, so nothing is known about the key. Nothing changed; read it again."
)
_NOT_SERVED = (
    "the coordinator keeps no effect records for {route} (it does not serve the "
    "route, or its registry keeps none), so nothing ran and nothing was recorded. "
    "Only the Python coordinator serves the effect routes, on a registry that keeps "
    "effect records."
)
_DETACHED = (
    "this CoherentVolume has no coordinator attached, so it cannot {verb}: no "
    "coordinator can confirm it, and silence is never taken for unchanged. Nothing "
    "was sent."
)


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    """Coordinator config tuned for fast tests (no idle shutdown)."""
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=1.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


def _seed(root: Path, rel: str, content: bytes) -> None:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)


def _serve_naming_a_reconciler(root: Path) -> CoordinatorHTTPServer:
    """A strict coordinator for ``data/**`` serving in this process, started
    with ``.coherence/effect-reconciler.json`` naming :data:`_RECONCILER`."""
    coherence = root / ".coherence"
    coherence.mkdir(mode=0o700)
    for name in ("tracked.yaml", "strict_mode.yaml"):
        (coherence / name).write_text("- data/**\n")
    (coherence / "effect-reconciler.json").write_text(json.dumps({"format": 1, "reconciler": _RECONCILER}))
    server = CoordinatorHTTPServer(root, port=0, instance_id="effect-volume-reconciler")
    server.serve_in_thread()
    write_coordinator_pid_file(coherence, server.port, pid=os.getpid())
    return server


@pytest.fixture
def server(tmp_path: Path) -> Iterator[CoordinatorHTTPServer]:
    """A strict coordinator for ``data/**`` serving in this process, with
    ``data/plan.md`` on disk."""
    _seed(tmp_path, _PLAN, b"# Plan\n")
    coordinator = serve_in_process(tmp_path, "effect-volume")
    yield coordinator
    coordinator.shutdown()


VolumeFactory = Callable[..., CoherentVolume]


def _closing(built: list[CoherentVolume]) -> None:
    for volume in reversed(built):
        try:
            volume.close()
        except CoherenceError:
            pass  # a test that cut the volume off its coordinator leaves its close unconfirmed


@pytest.fixture
def volumes(tmp_path: Path, fast_cfg: LifecycleConfig, server: CoordinatorHTTPServer) -> Iterator[VolumeFactory]:
    """Build volumes on the served workspace; each is closed before the
    coordinator stops."""
    built: list[CoherentVolume] = []

    def build(on_error: str = "strict") -> CoherentVolume:
        built.append(CoherentVolume(tmp_path, managed=("data/**",), on_error=on_error, config=fast_cfg))
        return built[-1]

    yield build
    _closing(built)


def _member(vol: CoherentVolume) -> EffectBasisMember:
    """``data/plan.md`` at the version ``vol`` reads now."""
    _data, version = vol.read_with_version(_PLAN)
    return EffectBasisMember(_PLAN, version)


def _wire(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict]]:
    """Record the route and payload of every request the volumes send from here on."""
    real_post = coherent_volume_module._coordinator_post
    sent: list[tuple[str, dict]] = []

    def recording(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        sent.append((path, copy.deepcopy(payload)))
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", recording)
    return sent


def _script(monkeypatch: pytest.MonkeyPatch, route: str, answer: object) -> list[dict]:
    """Answer every request to ``route`` with ``answer`` instead of sending it,
    as a coordinator under that fault would: an exception is raised, anything
    else is returned as the parsed body. Every other request goes to the
    coordinator. Returns the payloads ``route`` was asked."""
    real_post = coherent_volume_module._coordinator_post
    asked: list[dict] = []

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path != route:
            return real_post(endpoint, path, payload, **kwargs)
        asked.append(dict(payload))
        if isinstance(answer, BaseException):
            raise answer
        return copy.deepcopy(answer)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)
    return asked


def _http_error(route: str, status: int, body: object) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(route, status, "scripted", {}, io.BytesIO(json.dumps(body).encode()))  # type: ignore[arg-type]


def _routes(sent: list[tuple[str, dict]]) -> list[str]:
    return [route for route, _payload in sent if route in _EFFECT_ROUTES]


def _call(vol: CoherentVolume, route: str) -> object:
    """One effect call on ``route`` with well-formed arguments."""
    if route == _BEGIN:
        return vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[EffectBasisMember(_PLAN, 1)])
    if route == _SETTLE:
        return vol.effect_settle(_KEY, settled_as="confirmed", evidence_digest=_EVIDENCE)
    return vol.get_effect_record(_KEY)


# -- each answer becomes its outcome ------------------------------------------


def test_an_admitted_begin_records_the_key_unknown_under_this_session(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The coordinator records the key ``unknown`` with this volume's session
    as the owner, on its file-backed store, and the volume sends one request."""
    vol = volumes()
    member = _member(vol)
    sent = _wire(monkeypatch)

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    assert type(outcome) is EffectBeginAdmitted, outcome
    assert outcome.durable is True
    record = outcome.record
    assert (record.key, record.payload_digest, record.state) == (_KEY, _PAYLOAD, "unknown")
    assert record.owner == caller_principal_identity(vol.session_id)
    assert record.basis == (member,)
    assert _routes(sent) == [_BEGIN]
    assert set(sent[-1][1]) == {"session_id", "agent_id", "key", "payload_digest", "basis"}
    assert sent[-1][1]["agent_id"] == vol.incarnation


def test_a_recorded_key_refuses_every_later_begin_with_its_record(volumes: VolumeFactory) -> None:
    """A key recorded ``unknown`` answers ``effect_outcome_unknown`` whatever
    the payload; once settled, the same payload answers by its state and
    another payload is a mismatch. Each refusal carries the stored record."""
    vol = volumes()
    member = _member(vol)
    vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    unknown = vol.effect_begin(_KEY, payload_digest=_OTHER_PAYLOAD, basis_members=[member])
    vol.effect_settle(_KEY, settled_as="confirmed", evidence_digest=_EVIDENCE)
    confirmed = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])
    mismatch = vol.effect_begin(_KEY, payload_digest=_OTHER_PAYLOAD, basis_members=[member])

    assert type(unknown) is EffectBeginRefused
    assert (unknown.reason, unknown.record.state) == ("effect_outcome_unknown", "unknown")  # type: ignore[union-attr]
    assert (confirmed.reason, confirmed.record.state) == ("effect_already_confirmed", "confirmed")  # type: ignore[union-attr]
    assert (mismatch.reason, mismatch.record.payload_digest) == ("effect_payload_mismatch", _PAYLOAD)  # type: ignore[union-attr]


def test_a_rejected_key_refuses_a_later_begin(volumes: VolumeFactory) -> None:
    vol = volumes()
    member = _member(vol)
    vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])
    vol.effect_settle(_KEY, settled_as="rejected", evidence_digest=_EVIDENCE)

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    assert type(outcome) is EffectBeginRefused
    assert (outcome.reason, outcome.record.state) == ("effect_key_rejected", "rejected")  # type: ignore[union-attr]


def test_a_begin_on_a_moved_input_is_refused_and_records_nothing(volumes: VolumeFactory) -> None:
    """The basis moved after the read: the begin is refused naming the member
    as passed, no record is kept, and the key stays fresh."""
    vol = volumes()
    member = _member(vol)
    vol.write(_PLAN, b"# Plan, revised\n")

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    assert outcome == EffectBeginRefused("effect_basis_stale", None, (member,))
    assert vol.get_effect_record(_KEY) is None


def test_the_owner_settles_once_and_a_second_settle_is_refused(volumes: VolumeFactory) -> None:
    vol = volumes()
    vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[_member(vol)])

    settled = vol.effect_settle(_KEY, settled_as="confirmed", evidence_digest=_EVIDENCE)
    again = vol.effect_settle(_KEY, settled_as="rejected", evidence_digest=_EVIDENCE)

    assert type(settled) is EffectSettled
    owner = caller_principal_identity(vol.session_id)
    assert (settled.record.state, settled.record.settled_by, settled.record.evidence_digest) == (
        "confirmed", owner, _EVIDENCE,
    )
    assert type(again) is EffectSettleRefused
    assert (again.reason, again.record) == ("effect_already_settled", settled.record)


def test_a_settle_of_a_key_never_begun_is_not_found(volumes: VolumeFactory) -> None:
    outcome = volumes().effect_settle("never-begun", settled_as="confirmed", evidence_digest=_EVIDENCE)

    assert outcome == EffectSettleRefused("effect_not_found", None)


def test_another_session_cannot_settle_the_key(volumes: VolumeFactory) -> None:
    owner, other = volumes(), volumes()
    owner.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[_member(owner)])

    outcome = other.effect_settle(_KEY, settled_as="rejected", evidence_digest=_EVIDENCE)

    assert type(outcome) is EffectSettleRefused
    assert (outcome.reason, outcome.record.state) == ("effect_not_owner", "unknown")  # type: ignore[union-attr]


def test_the_owner_settles_after_a_reacquire_starts_a_new_attempt(volumes: VolumeFactory) -> None:
    """The owner is the session, never the attempt: a reacquire mints a new
    attempt, and that attempt still settles the key it began."""
    vol = volumes()
    vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[_member(vol)])
    attempt = vol.incarnation
    vol.reacquire(_PLAN)
    assert vol.incarnation != attempt, "control: the reacquire started a new attempt"

    outcome = vol.effect_settle(_KEY, settled_as="confirmed", evidence_digest=_EVIDENCE)

    assert type(outcome) is EffectSettled
    assert outcome.record.settled_by == outcome.record.owner == caller_principal_identity(vol.session_id)


def test_the_record_read_answers_the_stored_record_or_none(volumes: VolumeFactory) -> None:
    owner, reader = volumes(), volumes()
    admitted = owner.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[_member(owner)])

    assert isinstance(admitted, EffectBeginAdmitted)
    record = reader.get_effect_record(_KEY)
    assert type(record) is EffectRecord and record == admitted.record
    assert reader.get_effect_record("never-begun") is None


def test_a_named_reconciler_refuses_the_owners_settle(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """While the coordinator names a reconciler only it settles: the owner's
    settle is refused and the key stays unknown."""
    _seed(tmp_path, _PLAN, b"# Plan\n")
    server = _serve_naming_a_reconciler(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[_member(vol)])

        outcome = vol.effect_settle(_KEY, settled_as="rejected", evidence_digest=_EVIDENCE)

        assert type(outcome) is EffectSettleRefused
        assert (outcome.reason, outcome.record.state) == ("effect_reconciler_only", "unknown")  # type: ignore[union-attr]
    finally:
        vol.close()
        server.shutdown()


def test_a_remote_volume_sends_its_members_as_keys(
    tmp_path: Path, fast_cfg: LifecycleConfig, server: CoordinatorHTTPServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A remote volume's disk is not the coordinator's, so a member built with
    the default ``file`` kind is sent naming a key, and the coordinator
    resolves it to the key's row and admits the begin."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    endpoint = resolve_endpoint(tmp_path)
    key = "data/k.txt"
    _seed(tmp_path / "remote-a", key, b"k1")
    vol = CoherentVolume(
        tmp_path / "remote-a", config=fast_cfg,
        remote_endpoint=resolve_remote_endpoint("127.0.0.1", endpoint.port, endpoint.bearer),
    )
    try:
        _data, read = vol.read_for_basis(key)
        sent = _wire(monkeypatch)

        outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[EffectBasisMember(key, read.version)])

        assert type(outcome) is EffectBeginAdmitted, outcome
        assert [member["name_kind"] for member in sent[-1][1]["basis"]] == ["key"]
        assert outcome.record.basis == (EffectBasisMember(key, read.version, name_kind="key"),)
    finally:
        vol.close()


# -- each member is named as the volume's reads name its path -------------------

#: Each way a read can name ``data/plan.md`` other than by that path, given the
#: links :func:`_link_spellings` makes.
_SPELLINGS: dict[str, Callable[[Path], str]] = {
    "a link beside the file": lambda _root: "data/link.md",
    "a linked directory": lambda _root: "alias/plan.md",
    "the file's absolute path": lambda root: str(root / _PLAN),
    "the link's absolute path": lambda root: str(root / "data/link.md"),
    "a path that climbs back into the root": lambda _root: "data/../data/plan.md",
}


def _link_spellings(root: Path) -> None:
    (root / "data/link.md").symlink_to("plan.md")
    (root / "alias").symlink_to("data", target_is_directory=True)


@pytest.mark.parametrize("spelling", list(_SPELLINGS))
def test_a_member_named_as_its_read_was_reaches_the_row_that_read_reached(
    tmp_path: Path, volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, spelling: str,
) -> None:
    """The owner-generation recipe builds a member from the path it read. The
    volume names that member as the read named the path, through every link
    and from the root, so the begin finds the row the read reached and is
    admitted; the record names the file."""
    _link_spellings(tmp_path)
    vol = volumes()
    path = _SPELLINGS[spelling](tmp_path)
    _data, version, generation = vol.read_with_version_generation(path, want_registration=True)
    member = EffectBasisMember(path, version, owner_generation=generation, registration=vol.last_read_registration)
    sent = _wire(monkeypatch)

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    assert type(outcome) is EffectBeginAdmitted, outcome
    assert [sent_member["path"] for sent_member in sent[-1][1]["basis"]] == [_PLAN]
    assert outcome.record.basis == (replace(member, path=_PLAN),)


def test_stale_members_named_through_links_come_back_as_passed_in_request_order(
    tmp_path: Path, volumes: VolumeFactory,
) -> None:
    """A refused begin names each stale member as the caller passed it, link
    and all, in request order, so the caller reads again the path it holds."""
    _link_spellings(tmp_path)
    _seed(tmp_path, "data/notes.md", b"# Notes\n")
    vol = volumes()
    linked = EffectBasisMember("data/link.md", vol.read_with_version("data/link.md")[1])
    direct = EffectBasisMember("data/notes.md", vol.read_with_version("data/notes.md")[1])
    vol.write(_PLAN, b"# Plan, revised\n")
    vol.write("data/notes.md", b"# Notes, revised\n")

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[linked, direct])

    assert outcome == EffectBeginRefused("effect_basis_stale", None, (linked, direct))


def _linked(root: Path, rel: str, target: Path | str) -> str:
    (root / rel).symlink_to(target)
    return rel


#: Member paths no read of the volume can name, each made under the root and a
#: directory outside it.
_UNNAMEABLE: dict[str, Callable[[Path, Path], str]] = {
    "a link that leaves the root": lambda root, outside: _linked(root, "data/out.md", outside / "x.md"),
    "an absolute path outside the root": lambda _root, outside: str(outside / "x.md"),
    "a path that climbs out of the root": lambda _root, _outside: "../x.md",
    "a link that loops": lambda root, _outside: _linked(root, "data/loop.md", "loop.md"),
    "a path holding a NUL": lambda _root, _outside: "data/a\x00b.md",
    "a path holding a lone surrogate": lambda _root, _outside: "data/\ud800.md",
}


@_MODES
@pytest.mark.parametrize("case", list(_UNNAMEABLE))
def test_a_member_path_no_read_could_name_is_refused_before_sending(
    tmp_path: Path, tmp_path_factory: pytest.TempPathFactory, volumes: VolumeFactory,
    monkeypatch: pytest.MonkeyPatch, case: str, mode: str,
) -> None:
    """A member whose path leaves the volume's root or loops names no file a
    read of the volume reaches. It is refused naming the basis and the
    member's place, in both modes, its text never repeating the path, and
    nothing is sent."""
    outside = tmp_path_factory.mktemp("outside")
    (outside / "x.md").write_bytes(b"x\n")
    path = _UNNAMEABLE[case](tmp_path, outside)
    vol = volumes(on_error=mode)
    sent = _wire(monkeypatch)

    with pytest.raises(EffectInputInvalid) as raised:
        vol.effect_begin(
            _KEY, payload_digest=_PAYLOAD, basis_members=[EffectBasisMember(_PLAN, 1), EffectBasisMember(path, 1)],
        )

    assert raised.value.input_name == "basis"
    assert "basis[1]" in str(raised.value)
    assert path not in str(raised.value) and str(outside) not in str(raised.value)
    assert _routes(sent) == []
    assert not vol.is_degraded


@pytest.mark.parametrize("report", ["resolve raises on the loop", "resolve stops at the loop"])
def test_a_link_loop_is_refused_however_this_python_reports_it(
    tmp_path: Path, volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, report: str,
) -> None:
    """Python 3.11 and 3.12 raise when a resolve meets a link loop; from 3.13 a
    resolve stops at the loop. A test run covers only its own Python's way,
    so each way is driven here on every Python, and either is refused before
    sending."""
    loop = _linked(tmp_path, "data/loop.md", "loop.md")
    vol = volumes()
    real = vol._to_relative

    def resolve(path: str) -> tuple[Path, str]:
        if path != loop:
            return real(path)
        if report == "resolve raises on the loop":
            raise RuntimeError(f"Symlink loop from {path!r}")
        return tmp_path / loop, loop

    monkeypatch.setattr(vol, "_to_relative", resolve)
    sent = _wire(monkeypatch)

    with pytest.raises(EffectInputInvalid) as raised:
        vol.effect_begin(
            _KEY, payload_digest=_PAYLOAD, basis_members=[EffectBasisMember(_PLAN, 1), EffectBasisMember(loop, 1)],
        )

    assert raised.value.input_name == "basis"
    assert "basis[1]" in str(raised.value) and loop not in str(raised.value)
    assert _routes(sent) == []


def test_a_link_retargeted_since_the_read_is_told_apart_by_the_registration_read(
    tmp_path: Path, volumes: VolumeFactory,
) -> None:
    """Links are followed when the begin is sent. A link retargeted since the
    read names another file at the same version, which only the
    registration the read reported tells apart: the begin is refused, naming
    the member as passed."""
    _seed(tmp_path, "data/notes.md", b"# Notes\n")
    link = _linked(tmp_path, "data/current.md", "plan.md")
    vol = volumes()
    _data, version, _generation = vol.read_with_version_generation(link, want_registration=True)
    member = EffectBasisMember(link, version, registration=vol.last_read_registration)
    assert vol.read_with_version("data/notes.md")[1] == version
    (tmp_path / "data/next.md").symlink_to("notes.md")
    os.replace(tmp_path / "data/next.md", tmp_path / link)

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    assert outcome == EffectBeginRefused("effect_basis_stale", None, (member,))


def _remote_volume(tmp_path: Path, fast_cfg: LifecycleConfig, name: str) -> CoherentVolume:
    """A volume on ``tmp_path / name`` attached to the served coordinator as a
    remote one, whose disk is not the coordinator's."""
    endpoint = resolve_endpoint(tmp_path)
    return CoherentVolume(
        tmp_path / name, config=fast_cfg,
        remote_endpoint=resolve_remote_endpoint("127.0.0.1", endpoint.port, endpoint.bearer),
    )


def test_a_remote_volumes_stale_member_comes_back_as_passed(
    tmp_path: Path, fast_cfg: LifecycleConfig, server: CoordinatorHTTPServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A remote volume sends each member as a key; a stale one comes back as
    the caller passed it, its link and its file kind kept."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    key = "data/k.txt"
    _seed(tmp_path / "remote-c", key, b"k1")
    linked = _linked(tmp_path / "remote-c", "data/k-link.txt", "k.txt")
    vol = _remote_volume(tmp_path, fast_cfg, "remote-c")
    try:
        member = EffectBasisMember(linked, vol.read_with_version(linked)[1])
        vol.write(key, b"k2")

        outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

        assert outcome == EffectBeginRefused("effect_basis_stale", None, (member,))
    finally:
        vol.close()


def test_a_remote_volume_names_a_linked_member_by_the_key_its_read_named(
    tmp_path: Path, fast_cfg: LifecycleConfig, server: CoordinatorHTTPServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A remote volume reads its own disk, naming a path through its links, and
    sends the coordinator that name as a key; a member built from the linked
    path is sent as the same key, so the begin is admitted."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    key = "data/k.txt"
    _seed(tmp_path / "remote-b", key, b"k1")
    linked = _linked(tmp_path / "remote-b", "data/k-link.txt", "k.txt")
    vol = _remote_volume(tmp_path, fast_cfg, "remote-b")
    try:
        _data, version, generation = vol.read_with_version_generation(linked, want_registration=True)
        member = EffectBasisMember(
            linked, version, owner_generation=generation, registration=vol.last_read_registration,
        )
        sent = _wire(monkeypatch)

        outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

        assert type(outcome) is EffectBeginAdmitted, outcome
        assert [(sent_member["path"], sent_member["name_kind"]) for sent_member in sent[-1][1]["basis"]] == [
            (key, "key"),
        ]
    finally:
        vol.close()


# -- answers that may follow a landed record ------------------------------------

#: A well-formed record on the wire, so an answer carrying it is refused for
#: its reason alone.
_A_RECORD = record_to_wire(EffectRecord(
    key=_KEY, payload_digest=_PAYLOAD, state="unknown",
    owner=caller_principal_identity("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
    basis=(EffectBasisMember(_PLAN, 1),), begun_at=1.0,
))

#: Each fault a begin or settle can meet after it may have reached the
#: coordinator, with what the coordinator (or the network) answers.
_UNCONFIRMED_ANSWERS: dict[str, Callable[[str], object]] = {
    "the answer was lost after sending": lambda _r: CoordinatorUnavailable("scripted: reset", never_sent=False),
    "an HTTP 500": lambda route: _http_error(route, 500, {"error": "internal: RuntimeError"}),
    "the outcome-unknown answer": lambda _r: {
        "ok": False, "degraded": True, "reason": "commit_unconfirmed", "held_by": "watchdog_timeout",
    },
    "a reason outside the outcome's set": lambda route: (
        {"ok": False, "reason": "effect_vanished", "record": _A_RECORD, "stale_members": []}
        if route == _BEGIN else {"ok": False, "reason": "effect_vanished", "record": _A_RECORD}
    ),
    "the failure envelope": lambda _r: {"ok": False, "reason": "internal: RuntimeError"},
    "an object this client cannot read": lambda _r: {"ok": True},
    "JSON that is not an object": lambda _r: [],
}


@_MODES
@pytest.mark.parametrize("cause", list(_UNCONFIRMED_ANSWERS))
@pytest.mark.parametrize("route", [_BEGIN, _SETTLE])
def test_an_answer_that_may_follow_a_landed_record_raises_commit_unconfirmed(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, route: str, cause: str, mode: str,
) -> None:
    """In both modes: whether the record landed is unknown, so the call never
    returns an outcome and never reads as one that changed nothing. Sent once."""
    vol = volumes(on_error=mode)
    asked = _script(monkeypatch, route, _UNCONFIRMED_ANSWERS[cause](route))

    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")  # degrade mode warns of the lost answer and the 5xx first
        with pytest.raises(CommitUnconfirmed) as raised:
            _call(vol, route)

    assert str(raised.value) == (_BEGIN_UNCONFIRMED if route == _BEGIN else _SETTLE_UNCONFIRMED)
    assert len(asked) == 1, "an effect answer is never retried"


@pytest.mark.parametrize("route", [_BEGIN, _SETTLE])
def test_a_strict_request_that_never_left_raises_coordinator_unreachable(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, route: str,
) -> None:
    vol = volumes()
    asked = _script(monkeypatch, route, CoordinatorUnavailable("scripted: connection refused", never_sent=True))

    with pytest.raises(CoordinatorUnreachable) as raised:
        _call(vol, route)

    assert "did not land" in str(raised.value) and "do not run the effect" in str(raised.value)
    assert len(asked) == 1


_UNREAD_RECORDS: dict[str, tuple[Callable[[], object], type[CoherenceError]]] = {
    "the connection was refused": (
        lambda: CoordinatorUnavailable("scripted: connection refused", never_sent=True), CoordinatorUnreachable,
    ),
    "the answer was lost": (lambda: CoordinatorUnavailable("scripted: reset", never_sent=False), CoordinatorUnreachable),
    "an HTTP 500": (lambda: _http_error(_RECORD, 500, {"error": "internal: RuntimeError"}), CoordinatorFailed),
    "the failure envelope": (lambda: {"ok": False, "reason": "internal: RuntimeError"}, CoordinatorFailed),
    "the cut-short read": (lambda: {"ok": False, "degraded": True}, CoordinatorFailed),
    "an object this client cannot read": (lambda: {"ok": True, "record": None}, CoherenceError),
}


@pytest.mark.parametrize("cause", list(_UNREAD_RECORDS))
def test_a_record_read_with_no_usable_answer_raises_as_a_read(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, cause: str,
) -> None:
    """A read that gets nothing it can use is never taken for a key never
    begun: it raises the read's own error class."""
    answer, expected = _UNREAD_RECORDS[cause]
    vol = volumes()
    _script(monkeypatch, _RECORD, answer())

    with pytest.raises(CoherenceError) as raised:
        vol.get_effect_record(_KEY)

    assert type(raised.value) is expected, repr(raised.value)


def test_a_degrade_record_read_that_got_no_answer_raises_after_its_warning(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    vol = volumes(on_error="degrade")
    _script(monkeypatch, _RECORD, CoordinatorUnavailable("scripted: reset", never_sent=False))

    with pytest.warns(CoherenceDegradedWarning), pytest.raises(CoherenceError) as raised:
        vol.get_effect_record(_KEY)

    assert type(raised.value) is CoherenceError and str(raised.value) == _RECORD_UNREAD


# -- answers that ran nothing ----------------------------------------------------


@_MODES
@pytest.mark.parametrize("route", _EFFECT_ROUTES)
def test_a_coordinator_without_the_route_raises_effect_record_unsupported(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, route: str, mode: str,
) -> None:
    """A 404 means the coordinator does not serve the route, so nothing ran:
    the typed refusal in both modes, never counted degraded."""
    vol = volumes(on_error=mode)
    answer_with_status(monkeypatch, lambda path, _p: path == route, 404, forwarded=False)

    with pytest.raises(EffectRecordUnsupported) as raised:
        _call(vol, route)

    assert str(raised.value) == _NOT_SERVED.format(route=route)
    assert not vol.is_degraded


@pytest.mark.parametrize("route", _EFFECT_ROUTES)
def test_a_registry_without_effect_records_raises_effect_record_unsupported(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, route: str,
) -> None:
    vol = volumes()
    _script(monkeypatch, route, {"ok": False, "reason": "effect_record_unsupported"})

    with pytest.raises(EffectRecordUnsupported):
        _call(vol, route)


_REFUSED_INPUTS: dict[str, tuple[Callable[[CoherentVolume], object], str, str]] = {
    "a payload digest that is not one": (
        lambda vol: vol.effect_begin(
            _KEY, payload_digest="NOT-A-DIGEST", basis_members=[EffectBasisMember(_PLAN, 1)],
        ),
        "payload_digest", "NOT-A-DIGEST",
    ),
    "an empty basis": (lambda vol: vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[]), "basis", ""),
    "a member the coordinator does not track": (
        lambda vol: vol.effect_begin(
            _KEY, payload_digest=_PAYLOAD, basis_members=[EffectBasisMember("notes/n.txt", 1)],
        ),
        "basis", "notes/n.txt",
    ),
    "a settled state outside the two": (
        lambda vol: vol.effect_settle(_KEY, settled_as="SETTLED-SOMEHOW", evidence_digest=_EVIDENCE),
        "settled_as", "SETTLED-SOMEHOW",
    ),
    "an empty key": (lambda vol: vol.get_effect_record(""), "key", ""),
}


@_MODES
@pytest.mark.parametrize("case", list(_REFUSED_INPUTS))
def test_an_input_the_coordinator_refuses_raises_effect_input_invalid_naming_it(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, case: str, mode: str,
) -> None:
    """The coordinator's check is the one check of these inputs: its 400
    names the refused input, in both modes, and its text never repeats a
    refused value."""
    call, name, value = _REFUSED_INPUTS[case]
    vol = volumes(on_error=mode)
    sent = _wire(monkeypatch)

    with pytest.raises(EffectInputInvalid) as raised:
        call(vol)

    assert raised.value.input_name == name
    assert value == "" or value not in str(raised.value)
    assert len(_routes(sent)) == 1
    assert not vol.is_degraded


def test_a_member_that_is_not_an_effect_basis_member_raises_before_sending(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    vol = volumes()
    sent = _wire(monkeypatch)

    with pytest.raises(TypeError):
        vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[BasisMember(_PLAN, 1)])  # type: ignore[list-item]

    assert _routes(sent) == []


@_MODES
@pytest.mark.parametrize("route", _EFFECT_ROUTES)
def test_a_detached_volume_raises_and_sends_nothing(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch, route: str, mode: str,
) -> None:
    vol = volumes(on_error=mode)
    endpoint, vol._endpoint = vol._endpoint, None  # detached, as a degrade volume whose attach failed runs
    sent = _wire(monkeypatch)
    verb = {_BEGIN: "begin an effect", _SETTLE: "settle an effect", _RECORD: "read an effect record"}[route]

    try:
        with pytest.raises(CoherenceError) as raised:
            _call(vol, route)
    finally:
        vol._endpoint = endpoint

    assert type(raised.value) is CoherenceError
    assert str(raised.value) == _DETACHED.format(verb=verb)
    assert sent == []


# -- the caller principal ----------------------------------------------------------


def test_a_principal_refusal_the_same_nonce_cannot_cure_is_raised_without_resending(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The re-claim hands back the principal the coordinator refused, so the
    refusal is not about staleness: the typed refusal, the begin sent once."""
    vol = volumes()
    refusal = {"error": "refused", "reason": CALLER_PRINCIPAL_FOREIGN_REASON}
    real_post = coherent_volume_module._coordinator_post
    begins: list[dict] = []

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path != _BEGIN:
            return real_post(endpoint, path, payload, **kwargs)
        begins.append(payload)
        raise _http_error(path, 400, refusal)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)

    with pytest.raises(CallerPrincipalRefused) as raised:
        _call(vol, _BEGIN)

    assert raised.value.reason == CALLER_PRINCIPAL_FOREIGN_REASON
    assert len(begins) == 1


def test_a_stale_principal_is_re_claimed_and_the_begin_sent_once_more(
    volumes: VolumeFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The one re-send after a principal refusal stays: the coordinator refused
    the request before its registry, the same nonce claims the session's
    principal again, and the begin is admitted on its second sending."""
    vol = volumes()
    member = _member(vol)
    vol._principal = "A" * 43  # a principal the coordinator never issued for this session
    sent = _wire(monkeypatch)

    outcome = vol.effect_begin(_KEY, payload_digest=_PAYLOAD, basis_members=[member])

    assert type(outcome) is EffectBeginAdmitted, outcome
    assert _routes(sent) == [_BEGIN, _BEGIN]
