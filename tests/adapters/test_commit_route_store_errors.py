# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A store fault on a commit route answers outcome unknown.

A registry backed by a networked store raises :class:`CasIndeterminate` when a
call that changes state lost its answer after reaching the store,
:class:`CommitUnconfirmed` when it refused to promote a committer after the
version moved, and :class:`CasRetryable` when the store refused one call in a
way that proves that call changed nothing. On a commit route none of the three
settles the commit: the call that raised may itself have landed, or an earlier
call of the same commit did. So each route answers the coordinator's failure
envelope, which every library client already types as
:class:`CommitUnconfirmed`, never a refusal that says nothing landed
(``CommitPreempted``, the ``StaleView`` hold, or the corruption arm's plain
``CoherenceError``). ``/basis/commit`` answers its own outcome-unknown hold.

A preemption notice only enriches an answer: a store fault on its pop leaves
the answer unenriched rather than turning it into the envelope, and a commit
whose outcome is unknown never pops one.

The coordinator runs in this process, over its SQLite store, so its registry
members can be replaced by ones that raise as the networked store's do.
"""

from __future__ import annotations

import hashlib
import sqlite3
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import NoReturn
from uuid import UUID, uuid4

import pytest

from ccs.adapters import coherent_volume as coherent_volume_module
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.lifecycle import LifecycleConfig
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.exceptions import (
    CasIndeterminate,
    CasRetryable,
    CoherenceError,
    CommitPreempted,
    CommitUnconfirmed,
    StaleView,
)
from ccs.core.states import MESIState
from tests.coordinator_helpers import recorded_version, serve_in_process, write_holders
from tests.test_claude_code_coordinator_server import _Client

_REL = "data/shared.txt"
_OTHER = "data/other.txt"

#: The two store faults a commit's registry call raises.
_FAULTS = pytest.mark.parametrize(
    "fault", [CasIndeterminate, CasRetryable], ids=["indeterminate", "retryable"]
)


def _envelope(fault: type[BaseException]) -> str:
    """FROZEN duplicate of the failure envelope's reason for ``fault``
    (never imported from the code under test)."""
    return f"internal: {fault.__name__}"


def _raise_fault(fault: type[CoherenceError], artifact_id: object) -> NoReturn:
    # The cause token is an SQLSTATE, as the binding reports one: a lost
    # connection, a serialization failure.
    cause = "08006" if fault is CasIndeterminate else "40001"
    raise fault(artifact_id, cause)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=60.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


@dataclass(frozen=True)
class _Served:
    """A coordinator in this process, a strict volume and a raw route client
    on the same workspace, whose two tracked files are on disk."""

    server: CoordinatorHTTPServer
    vol: CoherentVolume
    client: _Client


def _serve(tmp_path: Path, cfg: LifecycleConfig) -> _Served:
    for rel, content in ((_REL, b"v1"), (_OTHER, b"o1")):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(content)
    server = serve_in_process(tmp_path, "commit-route-store-errors")
    vol = CoherentVolume(tmp_path, managed=("data/**",), on_error="strict", config=cfg)
    secret = load_secret(server.coordinator_root)
    assert secret is not None
    return _Served(server, vol, _Client("127.0.0.1", server.port, secret))


@pytest.fixture
def served(tmp_path: Path, fast_cfg: LifecycleConfig) -> Iterator[_Served]:
    ctx = _serve(tmp_path, fast_cfg)
    try:
        yield ctx
    finally:
        ctx.server.shutdown()


def _failing(fault: type[CoherenceError]) -> Callable[..., None]:
    """A registry member that raises ``fault`` whatever it is called with."""

    def failing(*_args, **_kwargs) -> NoReturn:
        _raise_fault(fault, None)

    return failing


def _raised(operation: Callable[[], object]) -> BaseException:
    with pytest.raises(CoherenceError) as raised:
        operation()
    return raised.value


# -- the commits, each as its client sends it ---------------------------------


def _write(ctx: _Served) -> Callable[[], object]:
    ctx.vol.read(_REL)
    return lambda: _raised(lambda: ctx.vol.write(_REL, b"v2"))


def _write_cas(ctx: _Served) -> Callable[[], object]:
    ctx.vol.read(_REL)
    return lambda: _raised(lambda: ctx.vol.write_cas(_REL, lambda _current: b"v2"))


def _publish(ctx: _Served) -> Callable[[], object]:
    _data, version = ctx.vol.read_with_version(_REL)
    _other, other_version = ctx.vol.read_with_version(_OTHER)
    writes = [(_REL, version, b"v2"), (_OTHER, other_version, b"o2")]
    return lambda: _raised(lambda: ctx.vol.atomic_publish(writes))


def _commit_if_basis(ctx: _Served) -> Callable[[], object]:
    _data, member = ctx.vol.read_for_basis(_REL)
    _other, target = ctx.vol.read_for_basis(_OTHER)
    return lambda: _raised(
        lambda: ctx.vol.commit_if_basis([member], _OTHER, target.version, b"o2")
    )


def _session_commit(ctx: _Served) -> Callable[[], object]:
    sid = str(uuid4())
    status, begun = ctx.client.post("/session/begin", {"session_id": sid, "read_set": [_REL]})
    assert status == 200 and begun.get("ok") is True, begun
    body = {"session_id": sid, "session_token": begun["session_token"], "path": _REL, "content": "v2"}
    return lambda: ctx.client.post("/session/commit", body)


def _restore_register(ctx: _Served) -> Callable[[], object]:
    """A restore whose member the coordinator holds at other bytes than the
    checkpoint captured, so registering it commits."""
    sid = str(uuid4())
    status, read = ctx.client.post(
        "/hooks/pre-read", {"session_id": sid, "path": _REL, "content_hash": _sha(b"v1")}
    )
    assert status == 200 and read.get("ok") is not False, read
    captured = _sha(b"restored")
    status, checkpoint = ctx.client.post("/workspace/checkpoint", {
        "session_id": sid, "name": "before", "window_min": 1.0, "window_max": 1.0,
        "members": [{"member_path": _REL, "native_token": "v1", "fingerprint": captured, "captured_at": 1.0}],
    })
    assert status == 200 and checkpoint.get("ok") is True, checkpoint
    body = {
        "session_id": sid, "checkpoint_id": checkpoint["checkpoint_id"],
        "writes": [{"member_path": _REL, "fingerprint": captured}],
    }
    return lambda: ctx.client.post("/workspace/restore/register", body)


@dataclass(frozen=True)
class _Commit:
    """A commit route as one client drives it, and the registry member that
    decides the commit."""

    member: str
    prepare: Callable[[_Served], Callable[[], object]]


_COMMITS: dict[str, _Commit] = {
    "post-edit write()": _Commit("set_artifact_and_content", _write),
    "post-edit-cas write_cas()": _Commit("commit_cas", _write_cas),
    "commit_all atomic_publish()": _Commit("commit_all", _publish),
    "basis commit_if_basis()": _Commit("commit_cas_if_basis", _commit_if_basis),
    "session commit": _Commit("commit_cas", _session_commit),
    "restore registration claim": _Commit("claim_checkpoint_registration", _restore_register),
    "restore registration commit": _Commit("commit_all", _restore_register),
}


def _assert_outcome_unknown(seen: object, fault: type[BaseException]) -> None:
    """A volume raised ``CommitUnconfirmed``, never a refusal that says
    nothing landed; a route driven directly answered the failure envelope."""
    if isinstance(seen, BaseException):
        assert isinstance(seen, CommitUnconfirmed), repr(seen)
        assert not isinstance(seen, (CommitPreempted, StaleView)), repr(seen)
        assert type(seen) is not CoherenceError, repr(seen)
        return
    assert seen == (200, {"ok": False, "reason": _envelope(fault)}), seen


@_FAULTS
@pytest.mark.parametrize("route", list(_COMMITS))
def test_commit_routes_map_registry_errors(
    served: _Served, route: str, fault: type[CoherenceError]
) -> None:
    """Each commit route's deciding registry member raising a store fault is
    answered outcome unknown: the volume's ``write()``, ``write_cas()``,
    ``atomic_publish()`` and ``commit_if_basis()`` raise ``CommitUnconfirmed``,
    and ``/session/commit`` and ``/workspace/restore/register`` answer the
    failure envelope.

    Prevents the generic arm's ``{ok: false, reason: <message>}``, which the
    volume reads as a preempted commit, a held batch or a corrupt one: each
    says the write did not land, so the caller abandons or blindly re-drives
    a commit the store may have recorded."""
    commit = _COMMITS[route]
    send = commit.prepare(served)

    with pytest.MonkeyPatch.context() as faulted:
        faulted.setattr(served.server.registry, commit.member, _failing(fault))
        seen = send()

    _assert_outcome_unknown(seen, fault)


def _landed_then_retryable(ctx: _Served, patch: pytest.MonkeyPatch, member: str) -> None:
    """Let ``member`` land its commit, then make the next state-map read raise
    ``CasRetryable``: a refusal that speaks for that read only."""
    real_member = getattr(ctx.server.registry, member)
    real_state_map = ctx.server.registry.get_state_map
    landed: list[bool] = []

    def landing(*args, **kwargs):
        result = real_member(*args, **kwargs)
        landed.append(True)
        return result

    def state_map(artifact_id):
        if landed:
            landed.clear()
            _raise_fault(CasRetryable, artifact_id)
        return real_state_map(artifact_id)

    patch.setattr(ctx.server.registry, member, landing)
    patch.setattr(ctx.server.registry, "get_state_map", state_map)


_LANDED: dict[str, tuple[str, str, Callable[[_Served], Callable[[], object]]]] = {
    "pessimistic persist": ("set_artifact_and_content", _REL, _write),
    "commit_cas": ("commit_cas", _REL, _write_cas),
    "commit_cas_if_basis": ("commit_cas_if_basis", _OTHER, _commit_if_basis),
}


@pytest.mark.parametrize("member", list(_LANDED))
def test_retryable_after_the_commit_landed_is_never_answered_not_landed(
    served: _Served, member: str
) -> None:
    """A ``CasRetryable`` from a read after the commit landed proves only that
    read changed nothing. The commit is answered outcome unknown and the
    volume raises ``CommitUnconfirmed``.

    Prevents reading the retryable refusal as "nothing landed": the version
    moved, and a caller told otherwise re-drives the commit over itself."""
    registry_member, rel, prepare = _LANDED[member]
    send = prepare(served)
    before = recorded_version(served.server, rel)

    with pytest.MonkeyPatch.context() as faulted:
        _landed_then_retryable(served, faulted, registry_member)
        seen = send()

    _assert_outcome_unknown(seen, CasRetryable)
    assert recorded_version(served.server, rel) == before + 1, "control: the commit landed"


def test_a_refused_promotion_on_post_edit_is_unconfirmed(served: _Served) -> None:
    """The store refusing to promote the committer to MODIFIED after its
    version moved raises ``CommitUnconfirmed``: post-edit answers the failure
    envelope and ``write()`` raises ``CommitUnconfirmed``.

    Prevents ``CommitPreempted``, which says the commit did not land after
    the version already moved."""
    send = _write(served)
    real_set_state = served.server.registry.set_agent_state

    def refusing_promotion(artifact_id, agent_id, state, **kwargs):
        if state is MESIState.MODIFIED and kwargs.get("trigger") == "commit":
            raise CommitUnconfirmed(f"commit_unconfirmed artifact={artifact_id} cause=promotion_refused")
        return real_set_state(artifact_id, agent_id, state, **kwargs)

    with pytest.MonkeyPatch.context() as faulted:
        faulted.setattr(served.server.registry, "set_agent_state", refusing_promotion)
        seen = send()

    _assert_outcome_unknown(seen, CommitUnconfirmed)
    assert _envelope(CommitUnconfirmed) in str(seen), str(seen)
    assert recorded_version(served.server, _REL) == 2, "control: the version moved"


def _queue_notice(ctx: _Served, victim: UUID, artifact_id: UUID) -> None:
    ctx.server.registry.record_preemption_notice(
        victim_agent_id=victim,
        artifact_id=artifact_id,
        preempter_agent_id=uuid4(),
        preempted_at_unix_ts=time.time() - 60,
    )


def _queue_notice_at_commit(ctx: _Served, seen: list[tuple[object, object]]) -> Callable[..., object]:
    """The volume's transport, queueing an older preemption notice for the
    writer just before its commit goes out, then recording the commit's
    answer and whether that notice was still queued when it came back."""
    real_post = coherent_volume_module._coordinator_post
    artifact_id = ctx.server.registry.lookup_artifact_id_by_name(_REL)

    def post(endpoint, path, payload, **kwargs):
        # Only the commit: the release write() sends afterwards goes by the
        # same route with success false.
        if path != "/hooks/post-edit" or payload.get("success") is False:
            return real_post(endpoint, path, payload, **kwargs)
        # The writer pre-edited already, which surfaced earlier notices; this
        # one is queued after, so only the commit's own arm could pop it.
        [writer] = write_holders(ctx.server, _REL)
        _queue_notice(ctx, UUID(writer), artifact_id)
        answer = real_post(endpoint, path, payload, **kwargs)
        seen.append((answer, ctx.server.registry.peek_preemption_notice(UUID(writer), artifact_id)))
        return answer

    return post


def test_an_indeterminate_post_edit_commit_never_pops_a_queued_notice(served: _Served) -> None:
    """A post-edit commit whose persist lost its answer, with an older
    preemption notice queued for the writer, answers the failure envelope:
    the notice stays queued and ``write()`` raises ``CommitUnconfirmed``.

    Prevents the generic arm's notice pop, which answers a commit the store
    may have recorded as ``commit_not_allowed ... preempted`` and consumes a
    notice about an earlier preemption."""
    send = _write(served)
    at_commit: list[tuple[object, object]] = []

    with pytest.MonkeyPatch.context() as faulted:
        faulted.setattr(coherent_volume_module, "_coordinator_post", _queue_notice_at_commit(served, at_commit))
        faulted.setattr(served.server.registry, "set_artifact_and_content", _failing(CasIndeterminate))
        seen = send()

    [(answer, queued)] = at_commit
    assert answer == {"ok": False, "reason": _envelope(CasIndeterminate)}, answer
    assert queued is not None, "the commit's answer consumed the queued notice"
    _assert_outcome_unknown(seen, CasIndeterminate)


def _preempted_post_edit(ctx: _Served) -> Callable[[], tuple[int, dict]]:
    """An editor whose write grant a peer's acquire took, which queues the
    editor a notice, about to post its commit."""
    editor, peer = str(uuid4()), str(uuid4())
    for who in (editor, peer):
        status, acquired = ctx.client.post("/hooks/pre-edit", {"session_id": who, "path": _REL})
        assert status == 200, acquired
    body = {"session_id": editor, "path": _REL, "content_hash": _sha(b"v2"), "success": True}
    return lambda: ctx.client.post("/hooks/post-edit", body)


@_FAULTS
def test_a_refused_commit_whose_notice_pop_fails_answers_unenriched(
    served: _Served, fault: type[CoherenceError]
) -> None:
    """A ``commit_not_allowed`` refusal whose notice pop raises a store fault
    answers the refusal's own reason with the generation pair, unenriched.

    Prevents the pop's fault reaching the failure envelope, which a volume
    reads as an unknown outcome for a commit the coordinator refused."""
    send = _preempted_post_edit(served)

    with pytest.MonkeyPatch.context() as faulted:
        faulted.setattr(served.server.registry, "pop_preemption_notice", _failing(fault))
        status, answer = send()

    unenriched = {key: value for key, value in answer.items() if key != "reason"}
    assert status == 200
    assert unenriched == {"ok": False, "captured_generation": 0, "owner_generation": 0}, answer
    assert answer["reason"].startswith("commit_not_allowed agent="), answer


def test_a_notice_pop_failing_any_other_way_still_answers_the_envelope(served: _Served) -> None:
    """Only the store's typed faults leave the answer unenriched. A pop that
    raises anything else is a failure the coordinator cannot classify, and
    answers the failure envelope as before."""
    send = _preempted_post_edit(served)

    def failing(*_args, **_kwargs):
        raise sqlite3.OperationalError("database is locked")

    with pytest.MonkeyPatch.context() as faulted:
        faulted.setattr(served.server.registry, "pop_preemption_notice", failing)
        answer = send()

    assert answer == (200, {"ok": False, "reason": "internal: OperationalError"}), answer


def test_a_pre_read_whose_notice_pop_is_refused_answers_without_notices(served: _Served) -> None:
    """A pre-read whose pending-notice pop raises ``CasRetryable`` answers the
    read without notices, and the notice stays queued for a later answer.

    Prevents the failure envelope, which refuses a read the coordinator
    admitted because an enrichment failed."""
    sid = str(uuid4())
    read = {"session_id": sid, "path": _REL, "content_hash": _sha(b"v1")}
    status, first = served.client.post("/hooks/pre-read", read)
    assert status == 200 and first.get("ok") is not False, first
    artifact_id = served.server.registry.lookup_artifact_id_by_name(_REL)
    [reader] = served.server.registry.get_state_map(artifact_id)
    _queue_notice(served, reader, artifact_id)

    with pytest.MonkeyPatch.context() as faulted:
        faulted.setattr(served.server.registry, "pop_pending_notices", _failing(CasRetryable))
        status, answer = served.client.post("/hooks/pre-read", read)

    assert status == 200
    assert answer.get("status") == "fresh", answer
    assert "preempted" not in str(answer), answer
    assert served.server.registry.peek_preemption_notice(reader, artifact_id) is not None
