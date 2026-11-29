# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record through the service: begin, settle and read.

The service adds no decision of its own. Each verb takes the caller principal's
session-level identity as ``caller``, hands it to the registry as the record's
owner, and returns the registry's answer as the registry built it. A registry
that keeps no effect records is refused with a typed error before anything
reaches it, and the service never keeps a record in its own process instead.

Scenarios that need a real store run on the shared ``registry`` fixture, so
both registries answer them:

- each verb's answer, admitted or refused, is the object the registry returned;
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
from uuid import UUID

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import EffectRecordStore, RegistryBase
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EffectRecordUnsupported,
    WatchdogAbandoned,
)
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_UNKNOWN,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectSettled,
    EffectSettleRefused,
)
from tests.test_registry_protocol_parity import BASE_METHODS, BASE_PROPERTIES

_KEY = "deploy-release-9"
_DIGEST = hashlib.sha256(b"deploy release 9 to prod").hexdigest()
_CALLER = UUID(int=91)
_OTHER_CALLER = UUID(int=92)
_BASIS = (EffectBasisMember("release/9.json", 4, owner_generation=1),)
_BEGUN_AT = 1_700_000_100.5
_SETTLED_AT = 1_700_000_103.75
# Odd spacing: the store keeps evidence byte for byte.
_EVIDENCE = '{"deploy_id":  "d-9", "status": "live"}'
_JOIN_TIMEOUT = 10.0


@pytest.fixture
def service(registry: Any) -> CoordinatorService:
    """The service over each of the shared fixture's registries."""
    return CoordinatorService(registry)


def _begin(
    service: CoordinatorService,
    *,
    caller: UUID = _CALLER,
    abort: threading.Event | None = None,
) -> Any:
    return service.effect_begin(
        _KEY,
        payload_digest=_DIGEST,
        basis_members=_BASIS,
        caller=caller,
        begun_at=_BEGUN_AT,
        abort=abort,
    )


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
        evidence=_EVIDENCE,
        settled_at=_SETTLED_AT,
        abort=abort,
    )


def _read(service: CoordinatorService) -> Any:
    return service.get_effect_record(_KEY)


def _spy(monkeypatch: pytest.MonkeyPatch, registry: Any, verb: str) -> list[object]:
    """Wrap ``registry``'s ``verb`` so every answer it returns is kept, in order."""
    answers: list[object] = []
    real = getattr(registry, verb)

    def spy(*args: Any, **kwargs: Any) -> object:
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
    answers = _spy(monkeypatch, service.registry, "effect_begin")

    outcome = _begin(service)

    assert len(answers) == 1
    assert outcome is answers[0]
    assert isinstance(outcome, EffectBeginAdmitted)
    assert outcome.durable is isinstance(service.registry, SqliteArtifactRegistry)
    record = outcome.record
    assert (record.key, record.payload_digest, record.state) == (_KEY, _DIGEST, EFFECT_STATE_UNKNOWN)
    assert (record.owner, record.basis, record.begun_at) == (_CALLER, _BASIS, _BEGUN_AT)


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


def test_a_settle_is_the_registry_answer_itself(service: CoordinatorService, monkeypatch: pytest.MonkeyPatch) -> None:
    _begin(service)
    answers = _spy(monkeypatch, service.registry, "effect_settle")

    outcome = _settle(service)

    assert len(answers) == 1
    assert outcome is answers[0]
    assert isinstance(outcome, EffectSettled)
    assert outcome.record.state == EFFECT_STATE_CONFIRMED
    assert outcome.record.evidence == _EVIDENCE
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
    assert record.evidence == _EVIDENCE


def test_a_read_of_a_key_never_begun_is_none(service: CoordinatorService) -> None:
    assert _read(service) is None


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

    def run() -> None:
        try:
            _begin(service, abort=abort)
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
    assert (record.state, record.evidence) == (EFFECT_STATE_UNKNOWN, None)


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
    "effect_begin": _begin,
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
        _begin(service)

    with pytest.raises(EffectRecordUnsupported):
        _read(service)
    with pytest.raises(EffectRecordUnsupported):
        _begin(service)
    assert backend.calls == []
