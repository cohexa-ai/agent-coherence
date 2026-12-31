# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents
"""An answer carries the coordinator epoch its work began under.

A registry whose store advances the number may read a newer one while an
answer is being built: another request's read refreshes it for the whole
process. Stamped afterwards, an answer that holds what was read before the
advance would carry the number that came after it. The shipped registries never
move their label, so these tests move it by hand at the worst moment, right
after the call the answer is built from.
"""
from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib import request as urlrequest
from uuid import UUID, uuid4

import pytest

from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.service import CoordinatorService
from ccs.core.types import SnapshotSession

_FILE = "plan.md"
_BEFORE, _AFTER = "7", "8"


@dataclass(frozen=True)
class _Served:
    """A running coordinator, and a caller of its routes."""

    server: CoordinatorHTTPServer
    headers: dict[str, str]

    def call(self, path: str, body: dict | None = None) -> dict:
        data = None if body is None else json.dumps(body).encode()
        request = urlrequest.Request(f"http://127.0.0.1:{self.server.port}{path}", data=data, headers=self.headers)
        with urlrequest.urlopen(request, timeout=10) as answer:
            seen = json.loads(answer.read())
        assert seen["ok"] is True, seen
        return seen


@pytest.fixture
def served(tmp_path: Path) -> Iterator[_Served]:
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="epoch-stamps")
    server.serve_in_thread()
    try:
        secret = load_secret(server.coordinator_root)
        yield _Served(server, {
            "Authorization": f"Bearer {secret}", "Host": "127.0.0.1", "Content-Type": "application/json",
        })
    finally:
        server.shutdown()


def _moves_after(owner: object, name: str, registry: object) -> None:
    """Make ``owner.name`` move the registry's epoch as it returns, as a read
    by another request would just after it."""
    called = getattr(owner, name)

    def call_then_move(*args: object, **kwargs: object) -> object:
        answer = called(*args, **kwargs)
        registry._coordinator_epoch = _AFTER  # noqa: SLF001 - stands for a store whose number rose
        return answer

    setattr(owner, name, call_then_move)


def _moves_as_the_hold_ends(registry: ArtifactRegistry) -> None:
    """Move the registry's epoch as its outermost hold is let go, the first
    moment another request can read a later one."""
    hold, depth = registry.abort_guard, 0

    @contextmanager
    def hold_then_move(*args: object, **kwargs: object) -> Iterator[object]:
        nonlocal depth
        depth += 1
        with hold(*args, **kwargs) as held:
            yield held
        depth -= 1
        if depth == 0:
            registry._coordinator_epoch = _AFTER  # noqa: SLF001

    registry.abort_guard = hold_then_move


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _checkpoint(served: _Served, sid: str) -> dict:
    return {
        "session_id": sid, "name": "before", "window_min": 1.0, "window_max": 1.0,
        "members": [
            {"member_path": _FILE, "native_token": "v1", "fingerprint": _digest("restored"), "captured_at": 1.0}
        ],
    }


def _session(served: _Served, sid: str) -> dict:
    begun = served.call("/session/begin", {"session_id": sid, "read_set": [_FILE]})
    return {"session_id": sid, "session_token": begun["session_token"]}


def _restore(served: _Served, sid: str) -> dict:
    created = served.call("/workspace/checkpoint", _checkpoint(served, sid))
    return {"session_id": sid, "checkpoint_id": created["checkpoint_id"]}


# A route, what its answer is built from (on the service, or on the registry
# where the route reads that itself), and the body of a call that succeeds.
_ROUTES: dict[str, tuple[str, Callable[[_Served, str], dict | None]]] = {
    "/session/commit": (
        "session_commit", lambda served, sid: {**_session(served, sid), "path": _FILE, "content": "v2"}
    ),
    "/session/commit_all": (
        "session_commit_all",
        lambda served, sid: {**_session(served, sid), "writes": [{"path": _FILE, "content": "v2"}]},
    ),
    "/workspace/checkpoint": ("create_workspace_checkpoint", _checkpoint),
    "/workspace/checkpoints": ("list_checkpoints", lambda served, sid: None),
    "/workspace/restore/status": (
        "set_workspace_checkpoint_restore_status",
        lambda served, sid: {**_restore(served, sid), "status": "in_progress"},
    ),
    "/workspace/restore/member": (
        "set_workspace_checkpoint_member_restore",
        lambda served, sid: {**_restore(served, sid), "member_path": _FILE, "restore_outcome": None},
    ),
    "/workspace/restore/register": (
        "register_workspace_restore",
        lambda served, sid: {
            **_restore(served, sid), "writes": [{"member_path": _FILE, "fingerprint": _digest("restored")}],
        },
    ),
}


@pytest.mark.parametrize("path", sorted(_ROUTES))
def test_a_route_answers_the_epoch_its_work_began_under(served: _Served, path: str) -> None:
    source, body_of = _ROUTES[path]
    registry, service = served.server.registry, served.server.service
    body = body_of(served, str(uuid4()))
    registry._coordinator_epoch = _BEFORE  # noqa: SLF001
    _moves_after(service if hasattr(service, source) else registry, source, registry)

    answer = served.call(path, body)

    assert registry.coordinator_epoch == _AFTER, "the epoch never moved, so the answer proves nothing"
    assert answer["coordinator_epoch"] == _BEFORE


def _service() -> tuple[CoordinatorService, ArtifactRegistry, UUID]:
    """A service, its registry at the first epoch, and an artifact in it."""
    registry = ArtifactRegistry()
    service = CoordinatorService(registry)
    artifact = service.register_artifact(name=_FILE, content="v1")
    registry._coordinator_epoch = _BEFORE  # noqa: SLF001
    return service, registry, artifact.id


def _begun(service: CoordinatorService, artifact_id: UUID) -> SnapshotSession:
    session = service.begin_session(read_set=[artifact_id], owner=uuid4(), created_at_tick=1)
    assert isinstance(session, SnapshotSession), session
    return session


def test_a_session_carries_no_epoch_read_after_its_cut() -> None:
    """Another request's read of the number can land as soon as the hold that
    took the cut is let go."""
    service, registry, artifact_id = _service()
    _moves_as_the_hold_ends(registry)
    session = _begun(service, artifact_id)
    assert registry.coordinator_epoch == _AFTER
    assert session.coordinator_epoch == _BEFORE


def test_a_session_carries_the_epoch_its_capture_read() -> None:
    """A registry that reads the number as it takes the cut answers a newer
    one than it held before the call, and the session carries that one."""
    service, registry, artifact_id = _service()
    capture = registry.capture_version_vector

    def read_then_capture(*args: object, **kwargs: object) -> object:
        registry._coordinator_epoch = _AFTER  # noqa: SLF001
        return capture(*args, **kwargs)

    registry.capture_version_vector = read_then_capture
    assert _begun(service, artifact_id).coordinator_epoch == _AFTER
