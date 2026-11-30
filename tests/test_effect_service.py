# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record through the service: begin, settle and read.

The service adds no decision of its own. Each verb takes the caller principal's
session-level identity as ``caller``, hands it to the registry as the record's
owner (a begin) or as the settler (a settle), and returns the registry's answer
as the registry built it. A coordinator may name a reconciler when it builds
the service; the service hands it to the registry on every settle, so while one
is named only it settles. A registry that keeps no effect records is refused
with a typed error before anything reaches it, and the service never keeps a
record in its own process instead.

Scenarios that need a real store run on the shared ``registry`` fixture, so
both registries answer them:

- each verb's answer, admitted or refused, is the object the registry returned;
- an input a peer writer moved between the caller's read (``basis_member``)
  and its begin refuses the begin ``effect_basis_stale``, and a begin on the
  input read again is admitted;
- the named reconciler, or none, reaches the registry on every settle;
- a begin whose watchdog fired while it waited for the registry lock writes no
  record, and a settle under an aborted guard leaves the record ``unknown``;
- a backend with the whole coordination surface and no effect records is
  refused on every verb, and nothing reaches it.
"""

from __future__ import annotations

import hashlib
import threading
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import EffectRecordStore, RegistryBase
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_BASIS_STALE_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EffectRecordUnsupported,
    WatchdogAbandoned,
)
from ccs.core.hashing import compute_content_hash
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_UNKNOWN,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectSettled,
    EffectSettleRefused,
)
from tests.effect_basis_helpers import BasisInput, current_basis
from tests.test_registry_protocol_parity import BASE_METHODS, BASE_PROPERTIES

_KEY = "deploy-release-9"
_DIGEST = hashlib.sha256(b"deploy release 9 to prod").hexdigest()
_CALLER = UUID(int=91)
_OTHER_CALLER = UUID(int=92)
_RECONCILER = UUID(int=93)
# The input the decision reads, as the registry holds it at the begin.
_INPUT = BasisInput("release/9.json", 4, with_generation=True)
# The basis of a begin refused before it reaches any registry.
_UNCHECKED_BASIS = (EffectBasisMember("release/9.json", 4, owner_generation=1),)
_BEGUN_AT = 1_700_000_100.5
_SETTLED_AT = 1_700_000_103.75
_EVIDENCE_DIGEST = hashlib.sha256(b'{"deploy_id": "d-9", "status": "live"}').hexdigest()
_JOIN_TIMEOUT = 10.0


@pytest.fixture
def service(registry: Any) -> CoordinatorService:
    """The service over each of the shared fixture's registries."""
    return CoordinatorService(registry)


def _basis(service: CoordinatorService) -> tuple[EffectBasisMember, ...]:
    return current_basis(service.registry, _INPUT)


def _begin(
    service: CoordinatorService,
    *,
    caller: UUID = _CALLER,
    abort: threading.Event | None = None,
    basis: tuple[EffectBasisMember, ...] | None = None,
) -> Any:
    return service.effect_begin(
        _KEY,
        payload_digest=_DIGEST,
        basis_members=_basis(service) if basis is None else basis,
        caller=caller,
        begun_at=_BEGUN_AT,
        abort=abort,
    )


def _begin_unchecked(service: CoordinatorService) -> Any:
    """A begin whose basis reads nothing from the registry, for a service
    that must refuse before anything reaches it."""
    return _begin(service, basis=_UNCHECKED_BASIS)


def _settle(
    service: CoordinatorService,
    *,
    caller: UUID = _CALLER,
    abort: threading.Event | None = None,
) -> Any:
    return service.effect_settle(
        _KEY,
        caller=caller,
        settled_as=EFFECT_STATE_CONFIRMED,
        evidence_digest=_EVIDENCE_DIGEST,
        settled_at=_SETTLED_AT,
        abort=abort,
    )


def _read(service: CoordinatorService) -> Any:
    return service.get_effect_record(_KEY)


def _spy(
    monkeypatch: pytest.MonkeyPatch, registry: Any, verb: str, calls: list[dict[str, Any]] | None = None
) -> list[object]:
    """Wrap ``registry``'s ``verb`` so every answer it returns is kept, in
    order, and every call's keyword arguments in ``calls`` when given."""
    answers: list[object] = []
    real = getattr(registry, verb)

    def spy(*args: Any, **kwargs: Any) -> object:
        if calls is not None:
            calls.append(kwargs)
        answer = real(*args, **kwargs)
        answers.append(answer)
        return answer

    monkeypatch.setattr(registry, verb, spy)
    return answers


# ---------------------------------------------------------------------------
# Each answer is the registry's own
# ---------------------------------------------------------------------------


def test_an_admitted_begin_is_the_registry_answer_itself(
    service: CoordinatorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    basis = _basis(service)
    answers = _spy(monkeypatch, service.registry, "effect_begin")

    outcome = _begin(service, basis=basis)

    assert len(answers) == 1
    assert outcome is answers[0]
    assert isinstance(outcome, EffectBeginAdmitted)
    assert outcome.durable is isinstance(service.registry, SqliteArtifactRegistry)
    record = outcome.record
    assert (record.key, record.payload_digest, record.state) == (_KEY, _DIGEST, EFFECT_STATE_UNKNOWN)
    assert (record.owner, record.basis, record.begun_at) == (_CALLER, basis, _BEGUN_AT)


def test_a_refused_begin_is_the_registry_answer_itself(
    service: CoordinatorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _begin(service)
    answers = _spy(monkeypatch, service.registry, "effect_begin")

    outcome = _begin(service, caller=_OTHER_CALLER)

    assert len(answers) == 1
    assert outcome is answers[0]
    assert isinstance(outcome, EffectBeginRefused)
    assert outcome.reason == EFFECT_OUTCOME_UNKNOWN_REASON
    assert outcome.record == first.record


def test_an_input_a_writer_moved_after_the_callers_read_refuses_the_begin(
    service: CoordinatorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The caller reads its input with ``basis_member``, decides, and begins;
    a peer commits that input in between. The begin is the registry's stale
    refusal, carrying the member as read, and stores nothing; on the input
    read again, the same key is admitted."""
    artifact_id = service.register_artifact(
        name="release/9.json", content="v1", content_hash=compute_content_hash("v1")
    ).id
    read = EffectBasisMember(**service.basis_member(artifact_id).member.to_wire())
    won = service.commit_cas(
        agent_id=uuid4(),
        artifact_id=artifact_id,
        expected_version=read.version,
        content_hash=compute_content_hash("peer"),
        content="peer",
    )
    assert isinstance(won, tuple), f"precondition: the peer's commit must win, got {won!r}"
    answers = _spy(monkeypatch, service.registry, "effect_begin")

    outcome = _begin(service, basis=(read,))

    assert outcome is answers[0]
    assert isinstance(outcome, EffectBeginRefused)
    assert (outcome.reason, outcome.record, outcome.stale_members) == (
        EFFECT_BASIS_STALE_REASON,
        None,
        (read,),
    )
    assert _read(service) is None
    again = EffectBasisMember(**service.basis_member(artifact_id).member.to_wire())
    assert isinstance(_begin(service, basis=(again,)), EffectBeginAdmitted)


def test_a_settle_is_the_registry_answer_itself(service: CoordinatorService, monkeypatch: pytest.MonkeyPatch) -> None:
    _begin(service)
    answers = _spy(monkeypatch, service.registry, "effect_settle")

    outcome = _settle(service)

    assert len(answers) == 1
    assert outcome is answers[0]
    assert isinstance(outcome, EffectSettled)
    assert outcome.record.state == EFFECT_STATE_CONFIRMED
    assert (outcome.record.settled_by, outcome.record.evidence_digest) == (_CALLER, _EVIDENCE_DIGEST)
    assert outcome.record.settled_at == _SETTLED_AT


def test_a_settle_by_another_caller_is_the_registry_refusal_itself(
    service: CoordinatorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The caller is the owner the registry compares: the identity that began
    the key settles it, and any other is refused with nothing written."""
    _begin(service)
    answers = _spy(monkeypatch, service.registry, "effect_settle")

    outcome = _settle(service, caller=_OTHER_CALLER)

    assert len(answers) == 1
    assert outcome is answers[0]
    assert isinstance(outcome, EffectSettleRefused)
    assert outcome.reason == EFFECT_NOT_OWNER_REASON
    assert service.registry.get_effect_record(_KEY).state == EFFECT_STATE_UNKNOWN


def test_a_read_is_the_registry_answer_itself(service: CoordinatorService, monkeypatch: pytest.MonkeyPatch) -> None:
    _begin(service)
    _settle(service)
    answers = _spy(monkeypatch, service.registry, "get_effect_record")

    record = _read(service)

    assert len(answers) == 1
    assert record is answers[0]
    assert record.evidence_digest == _EVIDENCE_DIGEST


def test_a_read_of_a_key_never_begun_is_none(service: CoordinatorService) -> None:
    assert _read(service) is None


# ---------------------------------------------------------------------------
# The reconciler
# ---------------------------------------------------------------------------


def test_a_service_names_no_reconciler_unless_built_with_one(service: CoordinatorService) -> None:
    named = CoordinatorService(service.registry, effect_reconciler=_RECONCILER)

    assert service.effect_reconciler is None
    assert named.effect_reconciler == _RECONCILER


@pytest.mark.parametrize("reconciler", [None, _RECONCILER], ids=["none-named", "reconciler-named"])
def test_every_settle_hands_the_registry_the_caller_and_the_named_reconciler(
    service: CoordinatorService, monkeypatch: pytest.MonkeyPatch, reconciler: UUID | None
) -> None:
    named = CoordinatorService(service.registry, effect_reconciler=reconciler)
    _begin(named)
    calls: list[dict[str, Any]] = []
    _spy(monkeypatch, service.registry, "effect_settle", calls)

    _settle(named, caller=_OTHER_CALLER)
    _settle(named)

    assert [(call["settler"], call["reconciler"]) for call in calls] == [
        (_OTHER_CALLER, reconciler),
        (_CALLER, reconciler),
    ]
    assert all(call["evidence_digest"] == _EVIDENCE_DIGEST for call in calls)


def test_with_a_reconciler_named_only_it_settles_through_the_service(service: CoordinatorService) -> None:
    """The caller that began the key is refused like any other; the reconciler
    settles it through a service built with it."""
    _begin(service)
    reconciling = CoordinatorService(service.registry, effect_reconciler=_RECONCILER)

    refused = [_settle(reconciling, caller=caller) for caller in (_CALLER, _OTHER_CALLER)]
    settled = _settle(reconciling, caller=_RECONCILER)

    assert [(type(r), r.reason) for r in refused] == [
        (EffectSettleRefused, EFFECT_RECONCILER_ONLY_REASON),
        (EffectSettleRefused, EFFECT_RECONCILER_ONLY_REASON),
    ]
    assert isinstance(settled, EffectSettled)
    assert (settled.record.owner, settled.record.settled_by) == (_CALLER, _RECONCILER)


# ---------------------------------------------------------------------------
# The watchdog abort
# ---------------------------------------------------------------------------


def test_a_begin_whose_watchdog_fired_while_it_waited_writes_no_record(
    service: CoordinatorService,
) -> None:
    """The watchdog fires while the begin waits for the registry lock, so the
    abort checked when the hold is won refuses it: no record, and the key is
    still fresh for the caller's next begin."""
    abort = threading.Event()
    raised: list[BaseException] = []
    basis = _basis(service)

    def run() -> None:
        try:
            _begin(service, abort=abort, basis=basis)
        except WatchdogAbandoned as exc:
            raised.append(exc)

    with service.registry.abort_guard():
        worker = threading.Thread(target=run)
        worker.start()
        abort.set()
    worker.join(_JOIN_TIMEOUT)

    assert not worker.is_alive()
    assert len(raised) == 1
    assert _read(service) is None
    assert isinstance(_begin(service), EffectBeginAdmitted)


def test_a_settle_under_an_aborted_guard_leaves_the_record_unknown(
    service: CoordinatorService,
) -> None:
    _begin(service)
    abort = threading.Event()
    abort.set()

    with pytest.raises(WatchdogAbandoned):
        _settle(service, abort=abort)

    record = _read(service)
    assert (record.state, record.settled_by, record.evidence_digest) == (EFFECT_STATE_UNKNOWN, None, None)


# ---------------------------------------------------------------------------
# A registry that keeps no effect records
# ---------------------------------------------------------------------------


class _CoordinationOnlyRegistry:
    """A backend with the whole coordination surface and no effect records, as
    the Postgres registry is today. Every coordination member is forwarded to
    an in-memory registry and its name logged, so a test sees whether anything
    reached the backend."""

    def __init__(self) -> None:
        self.inner = ArtifactRegistry()
        self.calls: list[str] = []


def _forwarded_method(name: str) -> Callable[..., Any]:
    def member(self: _CoordinationOnlyRegistry, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(name)
        return getattr(self.inner, name)(*args, **kwargs)

    return member


def _forwarded_property(name: str) -> property:
    return property(lambda self: getattr(self.inner, name))


for _name in BASE_METHODS:
    setattr(_CoordinationOnlyRegistry, _name, _forwarded_method(_name))
for _name in BASE_PROPERTIES:
    setattr(_CoordinationOnlyRegistry, _name, _forwarded_property(_name))

_VERBS: dict[str, Callable[[CoordinatorService], Any]] = {
    "effect_begin": _begin_unchecked,
    "effect_settle": _settle,
    "get_effect_record": _read,
}


@pytest.fixture
def coordination_only() -> tuple[CoordinatorService, _CoordinationOnlyRegistry]:
    backend = _CoordinationOnlyRegistry()
    assert isinstance(backend, RegistryBase)
    assert not isinstance(backend, EffectRecordStore)
    service = CoordinatorService(backend)  # type: ignore[arg-type]
    backend.calls.clear()
    return service, backend


@pytest.mark.parametrize("verb", sorted(_VERBS))
def test_a_registry_without_effect_records_is_refused_before_anything_reaches_it(
    coordination_only: tuple[CoordinatorService, _CoordinationOnlyRegistry], verb: str
) -> None:
    service, backend = coordination_only

    with pytest.raises(EffectRecordUnsupported) as refused:
        _VERBS[verb](service)

    assert refused.value.reason == EFFECT_RECORD_UNSUPPORTED_REASON
    assert backend.calls == []  # not even the abort guard
    assert backend.inner.get_effect_record(_KEY) is None


def test_a_refused_begin_leaves_no_record_in_the_service_either(
    coordination_only: tuple[CoordinatorService, _CoordinationOnlyRegistry],
) -> None:
    """A record kept in the service's own process would answer the read below
    with it, and refuse the second begin as ``unknown``; a record lost with
    that process would then admit the key again after a restart."""
    service, backend = coordination_only

    with pytest.raises(EffectRecordUnsupported):
        _begin_unchecked(service)

    with pytest.raises(EffectRecordUnsupported):
        _read(service)
    with pytest.raises(EffectRecordUnsupported):
        _begin_unchecked(service)
    assert backend.calls == []
