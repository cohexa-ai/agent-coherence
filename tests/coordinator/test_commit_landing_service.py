# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The commit-landing mark on the coordinator service (#670, #248).

A compare-and-swap commit is recorded before its bytes replace the file. A win
that carries a landing claim marks the artifact, inside the win's own hold, with
the committer, the committed version, the committer's probe of the file from
before the commit and the time the mark was set. A plain write that brings an
editor probe is refused with :class:`CommitLanding` while a mark on the artifact
or another row of its fold bucket is in force and the writer is not its
committer. A mark lifts when the artifact's version moves, when a probe taken
after the mark shows a different file, or when the bound passes.

Every scenario runs on both registries unless it names one. Files are real
files under ``tmp_path``; a landing is a tmp file renamed over the target, as
every volume compare-and-swap kind writes its bytes after a win. Identities
follow the HTTP shape: a session-level identity is passed as ``caller`` and an
agent of it writes under its own composite id.
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import CheckpointMember
from ccs.coordinator.service import (
    CoordinatorService,
    LandingClaim,
    WriteSignals,
)
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core import commit_landing
from ccs.core.basis import ANSWER_PROCEED
from ccs.core.commit_landing import FileProbe, ProbeFailed, probe_file
from ccs.core.exceptions import (
    COMMIT_LANDING_REASON,
    WORKSPACE_REGISTRATION_COMMITTED,
    CommitLanding,
    OtherHolder,
)
from ccs.core.hashing import compute_content_hash
from ccs.core.states import MESIState
from ccs.core.substrate import sha256_hex
from ccs.core.types import WorkspaceRestoreWrite

#: A win helper: commits ``file`` for the session ``committer`` with
#: ``claim`` (or none) and answers the version the win recorded.
Win = Callable[[CoordinatorService, "_File", UUID, "LandingClaim | None"], int]


@pytest.fixture(params=["memory", "sqlite"])
def service(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[CoordinatorService]:
    """The service over each registry."""
    if request.param == "memory":
        yield CoordinatorService(ArtifactRegistry())
        return
    registry = SqliteArtifactRegistry(tmp_path / "commit-landing.db")
    yield CoordinatorService(registry)
    registry.close()


@dataclass(frozen=True)
class _File:
    """A tracked artifact and the file on disk it names."""

    artifact_id: UUID
    disk: Path


def _tracked(service: CoordinatorService, tmp_path: Path, name: str = "plan.md") -> _File:
    """A tracked path at version 1 whose file holds the same bytes."""
    disk = tmp_path / "work" / name
    disk.parent.mkdir(parents=True, exist_ok=True)
    disk.write_text("v1")
    artifact = service.register_artifact(
        name=name, content="v1", content_hash=compute_content_hash("v1")
    )
    return _File(artifact.id, disk)


def _land(file: _File, body: str) -> None:
    """A committer's disk write: stage a tmp beside the file and rename it over."""
    staged = file.disk.with_name(f".{file.disk.name}.landing")
    staged.write_text(body)
    os.replace(staged, file.disk)


def _claim(file: _File, committer: UUID) -> LandingClaim:
    """The claim a committer's request carries: its probe from before the commit."""
    return LandingClaim(committer=committer, probe=probe_file(file.disk))


def _version(service: CoordinatorService, file: _File) -> int:
    return service.registry.get_artifact(file.artifact_id).version


def _commit_cas(
    service: CoordinatorService, file: _File, committer: UUID, claim: LandingClaim | None
) -> int:
    won = service.commit_cas(
        agent_id=uuid4(),
        artifact_id=file.artifact_id,
        expected_version=_version(service, file),
        content_hash=compute_content_hash("cas"),
        content="cas",
        caller=committer,
        landing_claim=claim,
    )
    assert isinstance(won, tuple), f"precondition: the commit must win, got {won!r}"
    return won[0].version


def _commit_if_basis(
    service: CoordinatorService, file: _File, committer: UUID, claim: LandingClaim | None
) -> int:
    member = service.basis_member(file.artifact_id).member
    won = service.commit_if_basis(
        [member], member, member.version, "basis",
        agent_id=uuid4(), caller=committer, landing_claim=claim,
    )
    assert won.answer.answer == ANSWER_PROCEED, won
    return won.artifact.version


def _session_commit_all(
    service: CoordinatorService, file: _File, committer: UUID, claim: LandingClaim | None
) -> int:
    session = service.begin_session(read_set=[file.artifact_id], owner=committer)
    won = service.session_commit_all(
        session.session_token,
        {file.artifact_id: ("publish", None)},
        caller=committer,
        landing_claims=None if claim is None else {file.artifact_id: claim},
    )
    assert isinstance(won, tuple), f"precondition: the publish must win, got {won!r}"
    return won[0].versions[file.artifact_id]


_WINS: dict[str, Win] = {
    "commit_cas": _commit_cas,
    "commit_if_basis": _commit_if_basis,
    "session_commit_all": _session_commit_all,
}


@pytest.fixture(params=sorted(_WINS))
def win(request: pytest.FixtureRequest) -> Win:
    """Each compare-and-swap entry point the coordinator's routes reach."""
    return _WINS[request.param]


def _plain_write(
    service: CoordinatorService,
    file: _File,
    session: UUID,
    probe: FileProbe | ProbeFailed,
    *,
    agent: UUID | None = None,
) -> WriteSignals:
    """A plain write's acquire by an agent of ``session`` that brings a probe."""
    return service.write(
        agent_id=agent or uuid4(),
        artifact_id=file.artifact_id,
        caller=session,
        editor_probe=probe,
    )


def _refused(
    service: CoordinatorService, file: _File, session: UUID, probe: FileProbe | ProbeFailed
) -> CommitLanding:
    with pytest.raises(CommitLanding) as caught:
        _plain_write(service, file, session, probe)
    return caught.value


def _snapshot(service: CoordinatorService, file: _File) -> dict:
    """What a refusal must leave as it was, read without side effects."""
    registry = service.registry
    return {
        "version": _version(service, file),
        "states": registry.get_state_map(file.artifact_id),
        "transients": registry.get_transient_map(file.artifact_id),
    }


# ---------------------------------------------------------------------------
# The refusal and the committer
# ---------------------------------------------------------------------------


def test_a_plain_write_from_another_session_inside_the_window_is_refused_and_changes_nothing(
    service: CoordinatorService, tmp_path: Path, win: Win
) -> None:
    file = _tracked(service, tmp_path)
    committer, editor, reader = uuid4(), uuid4(), uuid4()
    version = win(service, file, committer, _claim(file, committer))
    service.registry.set_agent_state(
        file.artifact_id, reader, MESIState.SHARED, trigger="fetch", tick=1
    )
    before = _snapshot(service, file)

    refused = _refused(service, file, editor, probe_file(file.disk))

    assert (refused.reason, refused.path, refused.committed_version) == (
        COMMIT_LANDING_REASON, "plan.md", 2,
    )
    assert version == 2
    assert type(refused.expires_in_sec) is int
    assert 1 <= refused.expires_in_sec <= commit_landing.COMMIT_LANDING_TTL_SEC
    # No transient, no invalidation of the reader, no grant to the editor.
    assert _snapshot(service, file) == before


def test_the_committers_own_plain_write_is_admitted_whichever_of_its_agents_sends_it(
    service: CoordinatorService, tmp_path: Path, win: Win
) -> None:
    file = _tracked(service, tmp_path)
    committer, subagent = uuid4(), uuid4()
    win(service, file, committer, _claim(file, committer))

    signals = _plain_write(service, file, committer, probe_file(file.disk), agent=subagent)

    assert service.registry.get_agent_state(file.artifact_id, subagent) == MESIState.EXCLUSIVE
    assert signals.commit_landing_expired_admit is False


def test_a_commit_that_never_lands_refuses_others_until_the_bound_and_never_its_committer(
    service: CoordinatorService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = _tracked(service, tmp_path)
    committer, committer_agent, editor, later = uuid4(), uuid4(), uuid4(), uuid4()
    monkeypatch.setattr(commit_landing, "COMMIT_LANDING_TTL_SEC", 10.5)
    _commit_cas(service, file, committer, _claim(file, committer))

    # The whole-second ceiling of the time left: 10.5 s less a few ms.
    assert _refused(service, file, editor, probe_file(file.disk)).expires_in_sec == 11
    _plain_write(service, file, committer, probe_file(file.disk), agent=committer_agent)
    assert service.registry.get_agent_state(file.artifact_id, committer_agent) == MESIState.EXCLUSIVE

    # The bound passes with the bytes still not on disk.
    monkeypatch.setattr(commit_landing, "COMMIT_LANDING_TTL_SEC", 0.0)
    healed = _plain_write(service, file, editor, probe_file(file.disk))
    assert healed.commit_landing_expired_admit is True
    # Counted once: the bound removed the mark, so the next admit reports nothing.
    assert _plain_write(service, file, later, probe_file(file.disk)).commit_landing_expired_admit is False


def test_a_write_refused_by_another_holder_leaves_an_expired_mark_for_the_next_admit(
    service: CoordinatorService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refusal changes nothing, the commit-landing marks included: the
    expired mark an acquire-or-fail write found is still there for the next
    admit, which counts it."""
    file = _tracked(service, tmp_path)
    committer, holder, editor, later = uuid4(), uuid4(), uuid4(), uuid4()
    _commit_cas(service, file, committer, _claim(file, committer))
    service.write(agent_id=uuid4(), artifact_id=file.artifact_id, caller=holder)
    monkeypatch.setattr(commit_landing, "COMMIT_LANDING_TTL_SEC", 0.0)

    with pytest.raises(OtherHolder):
        service.write(
            agent_id=uuid4(), artifact_id=file.artifact_id, caller=editor,
            if_unheld=True, editor_probe=probe_file(file.disk),
        )

    assert _plain_write(service, file, editor, probe_file(file.disk)).commit_landing_expired_admit is True
    assert _plain_write(service, file, later, probe_file(file.disk)).commit_landing_expired_admit is False


def test_the_committers_own_write_past_the_bound_leaves_the_mark_for_another_writer_to_count(
    service: CoordinatorService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mark would never have refused its committer, so the committer's
    admit past the bound is not the sign of an unlanded commit, and does not
    use up the admit that is."""
    file = _tracked(service, tmp_path)
    committer, committer_agent, editor = uuid4(), uuid4(), uuid4()
    _commit_cas(service, file, committer, _claim(file, committer))
    monkeypatch.setattr(commit_landing, "COMMIT_LANDING_TTL_SEC", 0.0)

    own = _plain_write(service, file, committer, probe_file(file.disk), agent=committer_agent)
    other = _plain_write(service, file, editor, probe_file(file.disk))

    assert own.commit_landing_expired_admit is False
    assert other.commit_landing_expired_admit is True


# ---------------------------------------------------------------------------
# What lifts a mark
# ---------------------------------------------------------------------------


def test_a_probe_taken_after_the_bytes_land_admits_and_clears_the_mark(
    service: CoordinatorService, tmp_path: Path, win: Win
) -> None:
    file = _tracked(service, tmp_path)
    committer, editor, editor_agent = uuid4(), uuid4(), uuid4()
    win(service, file, committer, _claim(file, committer))
    _land(file, "landed")

    signals = _plain_write(service, file, editor, probe_file(file.disk), agent=editor_agent)

    assert service.registry.get_agent_state(file.artifact_id, editor_agent) == MESIState.EXCLUSIVE
    assert signals.commit_landing_expired_admit is False
    # The mark is gone: a writer whose probe failed, which a mark in force
    # would refuse, is admitted now.
    _plain_write(service, file, uuid4(), ProbeFailed())


def test_an_editor_probe_taken_before_a_newer_mark_is_refused_though_it_differs(
    service: CoordinatorService, tmp_path: Path
) -> None:
    file = _tracked(service, tmp_path)
    first, second, editor = uuid4(), uuid4(), uuid4()
    _commit_cas(service, file, first, _claim(file, first))
    editor_probe = probe_file(file.disk)
    # Between the editor's probe and its check: the first commit lands and a
    # second commit wins.
    _land(file, "first")
    second_claim = _claim(file, second)
    newer = _commit_cas(service, file, second, second_claim)
    assert editor_probe != second_claim.probe, "precondition: the probes must differ"

    refused = _refused(service, file, editor, editor_probe)

    assert (newer, refused.committed_version) == (3, 3)


def test_a_version_moved_by_a_later_plain_commit_admits(
    service: CoordinatorService, tmp_path: Path
) -> None:
    file = _tracked(service, tmp_path)
    committer, committer_agent, editor = uuid4(), uuid4(), uuid4()
    _commit_cas(service, file, committer, _claim(file, committer))
    # The committer heals its own unlanded commit with a plain write and commit.
    _plain_write(service, file, committer, probe_file(file.disk), agent=committer_agent)
    service.commit(
        agent_id=committer_agent, artifact_id=file.artifact_id, content="healed", caller=committer
    )
    assert _version(service, file) == 3

    # The file on disk is untouched, so only the moved version lifts the mark.
    signals = _plain_write(service, file, editor, probe_file(file.disk))

    assert signals.commit_landing_expired_admit is False


def test_a_commit_of_the_bytes_already_on_disk_still_refuses_until_its_rename(
    service: CoordinatorService, tmp_path: Path
) -> None:
    file = _tracked(service, tmp_path)
    committer, editor = uuid4(), uuid4()
    won = service.commit_cas(
        agent_id=uuid4(),
        artifact_id=file.artifact_id,
        expected_version=1,
        content_hash=compute_content_hash("v1"),
        content="v1",
        caller=committer,
        landing_claim=_claim(file, committer),
    )
    assert isinstance(won, tuple), f"precondition: the commit must win, got {won!r}"
    # The recorded hash already matches the file, yet the rename is still to come.
    assert won[0].content_hash == compute_content_hash(file.disk.read_text())

    assert _refused(service, file, editor, probe_file(file.disk)).committed_version == 2


def test_a_newer_win_overwrites_the_mark_and_the_first_landing_clears_it(
    service: CoordinatorService, tmp_path: Path
) -> None:
    file = _tracked(service, tmp_path)
    first, second, editor = uuid4(), uuid4(), uuid4()
    _commit_cas(service, file, first, _claim(file, first))
    newer = _commit_cas(service, file, second, _claim(file, second))

    # The newer mark names the newer committer, so the first one is refused.
    assert _refused(service, file, first, probe_file(file.disk)).committed_version == newer
    # A known limit: the newer mark recorded the file as it was before either
    # commit landed, so the first commit's landing already lifts it.
    _land(file, "first")
    _plain_write(service, file, editor, probe_file(file.disk))


# ---------------------------------------------------------------------------
# Who is checked
# ---------------------------------------------------------------------------


def test_a_write_with_no_probe_is_never_refused(
    service: CoordinatorService, tmp_path: Path, win: Win
) -> None:
    file = _tracked(service, tmp_path)
    committer, editor = uuid4(), uuid4()
    win(service, file, committer, _claim(file, committer))

    signals = service.write(agent_id=editor, artifact_id=file.artifact_id, caller=editor)

    assert service.registry.get_agent_state(file.artifact_id, editor) == MESIState.EXCLUSIVE
    assert signals.commit_landing_expired_admit is False


def test_a_failed_probe_counts_as_not_landed(service: CoordinatorService, tmp_path: Path) -> None:
    file = _tracked(service, tmp_path)
    committer, editor = uuid4(), uuid4()
    _commit_cas(service, file, committer, _claim(file, committer))
    _land(file, "landed")

    assert _refused(service, file, editor, ProbeFailed()).committed_version == 2


def _unseen(committer: UUID) -> LandingClaim:
    """The claim of a committer whose look at its file failed."""
    return LandingClaim(committer=committer, probe=ProbeFailed())


def test_a_mark_whose_committer_never_saw_the_file_outlives_every_probe_until_the_bound(
    service: CoordinatorService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, win: Win
) -> None:
    """With nothing to compare a later look against, no look shows the bytes
    landed: only the bound or a moved version lifts the mark."""
    file = _tracked(service, tmp_path)
    committer, editor = uuid4(), uuid4()
    version = win(service, file, committer, _unseen(committer))
    _land(file, "landed")

    # Taken after the mark, of a file the landing replaced: the look that lifts
    # a mark whose committer saw the file.
    assert _refused(service, file, editor, probe_file(file.disk)).committed_version == version

    monkeypatch.setattr(commit_landing, "COMMIT_LANDING_TTL_SEC", 0.0)
    assert _plain_write(service, file, editor, probe_file(file.disk)).commit_landing_expired_admit is True


def test_a_mark_whose_committer_never_saw_the_file_lifts_when_the_version_moves(
    service: CoordinatorService, tmp_path: Path
) -> None:
    file = _tracked(service, tmp_path)
    committer, committer_agent, editor = uuid4(), uuid4(), uuid4()
    _commit_cas(service, file, committer, _unseen(committer))
    _land(file, "landed")
    assert _refused(service, file, editor, probe_file(file.disk)).committed_version == 2

    _plain_write(service, file, committer, probe_file(file.disk), agent=committer_agent)
    service.commit(
        agent_id=committer_agent, artifact_id=file.artifact_id, content="healed", caller=committer
    )
    signals = _plain_write(service, file, editor, probe_file(file.disk))

    assert signals.commit_landing_expired_admit is False


def test_a_fold_bucket_sibling_spelling_is_refused(tmp_path: Path) -> None:
    """SQLite only: the in-memory registry keeps names exact."""
    registry = SqliteArtifactRegistry(tmp_path / "bucket.db")
    try:
        service = CoordinatorService(registry)
        disk = tmp_path / "work" / "plan.md"
        disk.parent.mkdir(parents=True)
        disk.write_text("v1")
        alias = service.register_artifact(name="./plan.md", content="v1").id
        head = service.register_artifact(name="plan.md", content="v1").id
        registry.build_fold_index("none")
        assert registry.fold_bucket_peers(alias) == [head], "precondition: one bucket"
        committer, editor = uuid4(), uuid4()
        version = _commit_cas(service, _File(head, disk), committer, _claim(_File(head, disk), committer))

        refused = _refused(service, _File(alias, disk), editor, probe_file(disk))

        assert (refused.path, refused.committed_version) == ("./plan.md", version)
        assert registry.get_state_map(alias) == {}
    finally:
        registry.close()


# ---------------------------------------------------------------------------
# Who marks
# ---------------------------------------------------------------------------


def _session_commit(service: CoordinatorService, file: _File, committer: UUID) -> None:
    session = service.begin_session(read_set=[file.artifact_id], owner=committer)
    won = service.session_commit(session.session_token, file.artifact_id, "session", caller=committer)
    assert isinstance(won, tuple), f"precondition: the commit must win, got {won!r}"


def _workspace_restore(service: CoordinatorService, file: _File, committer: UUID) -> None:
    fingerprint = sha256_hex(b"restored")
    member = CheckpointMember(
        member_path="plan.md", artifact_id=None, native_token="7",
        fingerprint=fingerprint, captured_at=100.0,
    )
    record = service.create_workspace_checkpoint(
        name="cp", owner=committer, members=[member],
        window_min=100.0, window_max=100.0, issued_at_tick=101,
    )
    result = service.register_workspace_restore(
        checkpoint_id=record.checkpoint_id,
        controller=committer,
        writes=(WorkspaceRestoreWrite("plan.md", fingerprint),),
    )
    assert result.status is WORKSPACE_REGISTRATION_COMMITTED, result


def _claimless(kind: str) -> Callable[[CoordinatorService, _File, UUID], None]:
    """A route that passes no claim: a key-named request, or an in-process caller."""

    def commit(service: CoordinatorService, file: _File, committer: UUID) -> None:
        _WINS[kind](service, file, committer, None)

    return commit


_UNMARKED: dict[str, Callable[[CoordinatorService, _File, UUID], None]] = {
    "session_commit": _session_commit,
    "register_workspace_restore": _workspace_restore,
    **{f"{kind}_without_a_claim": _claimless(kind) for kind in _WINS},
}


@pytest.mark.parametrize("commit", sorted(_UNMARKED))
def test_a_commit_without_a_landing_claim_leaves_no_mark(
    service: CoordinatorService, tmp_path: Path, commit: str
) -> None:
    file = _tracked(service, tmp_path)
    committer, editor = uuid4(), uuid4()
    before = _version(service, file)
    _UNMARKED[commit](service, file, committer)
    assert _version(service, file) == before + 1, "precondition: the commit must win"

    # A failed probe is refused by any mark in force; this one is admitted.
    signals = _plain_write(service, file, editor, ProbeFailed())

    assert signals.commit_landing_expired_admit is False


def test_a_multi_member_publish_marks_every_member_with_the_caller_as_committer(
    service: CoordinatorService, tmp_path: Path
) -> None:
    plan, brief = _tracked(service, tmp_path, "plan.md"), _tracked(service, tmp_path, "brief.md")
    caller = uuid4()
    session = service.begin_session(read_set=[plan.artifact_id, brief.artifact_id], owner=caller)
    won = service.session_commit_all(
        session.session_token,
        {plan.artifact_id: ("plan v2", None), brief.artifact_id: ("brief v2", None)},
        caller=caller,
        landing_claims={plan.artifact_id: _claim(plan, caller), brief.artifact_id: _claim(brief, caller)},
    )
    assert isinstance(won, tuple), f"precondition: the publish must win, got {won!r}"
    versions = won[0].versions
    # The registry records the publish under the session token's committer id.
    token_writer = uuid5(NAMESPACE_URL, session.session_token)

    for file in (plan, brief):
        for other in (uuid4(), token_writer):
            refused = _refused(service, file, other, probe_file(file.disk))
            assert refused.committed_version == versions[file.artifact_id]
        _plain_write(service, file, caller, probe_file(file.disk))


# ---------------------------------------------------------------------------
# The mark and the check are ordered by the registry hold
# ---------------------------------------------------------------------------


class _AfterFullRelease:
    """Stands in for a registry's reentrant lock. Once armed, each time the
    arming thread releases it fully it runs ``callback`` (disarmed meanwhile),
    until the callback answers True."""

    def __init__(self, inner: threading.RLock) -> None:
        self._inner = inner
        self._depth = 0
        self._thread: int | None = None
        self._callback: Callable[[], bool] | None = None

    def arm(self, callback: Callable[[], bool]) -> None:
        self._thread = threading.get_ident()
        self._callback = callback

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        acquired = self._inner.acquire(blocking, timeout)
        if acquired and threading.get_ident() == self._thread:
            self._depth += 1
        return acquired

    def release(self) -> None:
        mine = threading.get_ident() == self._thread
        if mine:
            self._depth -= 1
        self._inner.release()
        if mine and self._depth == 0 and self._callback is not None:
            callback, self._callback = self._callback, None
            if not callback():
                self._callback = callback

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *exc_info: object) -> None:
        self.release()


def test_a_write_that_runs_as_the_wins_hold_releases_meets_the_mark(
    service: CoordinatorService, tmp_path: Path, win: Win
) -> None:
    file = _tracked(service, tmp_path)
    committer, editor = uuid4(), uuid4()
    claim = _claim(file, committer)
    outcomes: list[str] = []

    def write_once_the_win_is_recorded() -> bool:
        if _version(service, file) == 1:
            return False
        try:
            _plain_write(service, file, editor, probe_file(file.disk))
            outcomes.append("admitted")
        except CommitLanding:
            outcomes.append("refused")
        return True

    inner = service.registry._lock
    hook = _AfterFullRelease(inner)
    service.registry._lock = hook
    try:
        hook.arm(write_once_the_win_is_recorded)
        win(service, file, committer, claim)
    finally:
        service.registry._lock = inner

    assert outcomes == ["refused"]
