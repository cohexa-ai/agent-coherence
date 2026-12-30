# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A batch with files that must not exist yet: a member at version 0.

Nobody has read such a file, so no read gives the batch a coordinator epoch for
it. The session the batch opens does, and the coordinator admits the member only
while it has no content recorded for the file. Real volumes against a real
coordinator over https, one that compares the number where a test says so.
"""

# ruff: noqa: F401, F811 - the fixtures come from the module that made them

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.exceptions import CasVersionConflict, CommitUnconfirmed, StaleView, ViewWedged
from tests.adapters.test_coherent_volume_epoch_token import (
    _A,
    _B,
    _UNTRACKED,
    _Desk,
    _publish,
    _scripted,
    certificates,
    desk,
    desks,
)
from tests.coordinator_helpers import recorded_version
from tests.tls_cert_helpers import requires_openssl

pytestmark = requires_openssl

_N1 = "data/new1.txt"
_N2 = "data/new2.txt"


@pytest.fixture
def comparing(desk: _Desk) -> _Desk:
    desk.compare()
    return desk


@pytest.fixture
def elsewhere(desk: _Desk, tmp_path: Path) -> Iterator[Callable[[], CoherentVolume]]:
    """Volumes that keep their files in a folder of their own."""
    made: list[CoherentVolume] = []

    def make() -> CoherentVolume:
        root = tmp_path / f"folder{len(made)}"
        root.mkdir()
        made.append(CoherentVolume(root, on_error="strict", remote_endpoint=desk.endpoint))
        return made[-1]

    yield make


def _refused(vol: CoherentVolume, *members: tuple[str, int]) -> CasVersionConflict:
    with pytest.raises(CasVersionConflict) as refused:
        _publish(vol, *members)
    return refused.value


def _held(vol: CoherentVolume, *members: tuple[str, int]) -> StaleView:
    with pytest.raises(StaleView) as held:
        _publish(vol, *members)
    return held.value


def _routes(desk: _Desk) -> list[str]:
    return [request.route for request in desk.requests]


# --- it lands ---------------------------------------------------------------------------


def test_files_that_do_not_exist_land_together_under_the_number_of_the_session(comparing: _Desk) -> None:
    vol = comparing.volume()
    assert _publish(vol, (_N1, 0), (_N2, 0)) == {_N1: 2, _N2: 2}
    assert comparing.named() == ["5"]
    assert (comparing.on_disk(_N1), comparing.on_disk(_N2)) == (b"mine", b"mine")


def test_the_next_batch_goes_on_from_the_versions_this_one_answered(comparing: _Desk) -> None:
    vol = comparing.volume()
    landed = _publish(vol, (_N1, 0), (_N2, 0))
    assert _publish(vol, *landed.items()) == {_N1: 3, _N2: 3}
    assert comparing.named() == ["5", "5"]


def test_an_answer_without_the_versions_leaves_a_new_file_at_version_2(
    comparing: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The session registered it at version 1, so the next batch can name 2."""
    comparing.file(_A)
    vol = comparing.volume()
    vol.read(_A)
    with monkeypatch.context() as silent:
        _scripted(comparing, silent, "/session/commit_all", lambda answer: {**answer, "versions": None})
        assert _publish(vol, (_A, 1), (_N1, 0)) == {_A: 2, _N1: 2}
    assert _publish(vol, (_A, 2), (_N1, 2)) == {_A: 3, _N1: 3}


def test_one_file_that_does_not_exist_lands_too(comparing: _Desk) -> None:
    assert _publish(comparing.volume(), (_N1, 0)) == {_N1: 2}
    assert comparing.on_disk(_N1) == b"mine"


@pytest.mark.parametrize("https", [True, False])
def test_a_coordinator_that_requires_no_number_takes_them_as_well(https: bool, desks: Callable[..., _Desk]) -> None:
    desk = desks(https=https)
    assert _publish(desk.volume(), (_N1, 0), (_N2, 0)) == {_N1: 2, _N2: 2}
    assert desk.named() == (["5"] if https else [None])


def test_a_label_that_is_no_number_is_not_named(desk: _Desk) -> None:
    desk.advance("a label")
    assert _publish(desk.volume(), (_N1, 0), (_N2, 0)) == {_N1: 2, _N2: 2}
    assert desk.named() == [None]


def test_a_new_file_beside_one_that_was_read_names_the_lower_number(comparing: _Desk) -> None:
    comparing.file(_A)
    vol = comparing.volume()
    vol.read(_A)
    assert _publish(vol, (_A, 1), (_N1, 0)) == {_A: 2, _N1: 2}
    comparing.commits()
    comparing.advance("6")
    held = _held(vol, (_A, 2), (_N2, 0))
    assert held.member_reason == "epoch_stale"
    assert comparing.named() == ["5"], "the file that was read decides, not the session's number"
    assert not (comparing.root / _N2).exists()


def test_a_batch_that_did_not_land_can_be_sent_again(comparing: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    """The session registers the paths, and that alone makes no file of them."""
    vol = comparing.volume()
    with monkeypatch.context() as advancing:
        _scripted(comparing, advancing, "/session/begin", lambda answer: comparing.advance("6") or answer)
        held = _held(vol, (_N1, 0), (_N2, 0))
    assert (held.member_reason, held.expected_version) == ("epoch_stale", 0)
    assert "version 0" in str(held)
    assert recorded_version(comparing.server, _N1) == 1
    assert _publish(vol, (_N1, 0), (_N2, 0)) == {_N1: 2, _N2: 2}
    assert comparing.named() == ["5", "6"]


# --- it does not, and says what to do ------------------------------------------------------


@pytest.mark.parametrize("https", [True, False])
def test_a_file_that_is_on_disk_is_not_new_and_nothing_is_sent(https: bool, desks: Callable[..., _Desk]) -> None:
    desk = desks(https=https)
    desk.file(_A, b"theirs")
    vol = desk.volume()
    desk.requests.clear()
    refused = _refused(vol, (_N1, 0), (_A, 0))
    assert (refused.reason, refused.artifact_id) == ("new_file_on_disk", _A)
    assert "does not track" in str(refused), "a version of 0 can come from a read too"
    assert desk.requests == []
    assert desk.on_disk(_A) == b"theirs" and not (desk.root / _N1).exists()


@pytest.mark.parametrize("https", [True, False])
@pytest.mark.parametrize(("then", "current"), [(None, 1), (b"edited outside", -1)], ids=["as recorded", "edited"])
def test_one_file_that_is_on_disk_is_refused_with_the_same_reason(
    then: bytes | None, current: int, https: bool, desks: Callable[..., _Desk]
) -> None:
    """A batch of one asks the coordinator, since an untracked file that was read
    is at version 0 too. The coordinator knows this one, so 0 says that it is new."""
    desk = desks(https=https)
    desk.file(_A, b"theirs")
    vol = desk.volume()
    vol.read(_A)
    if then is not None:
        desk.file(_A, then)
    desk.commits()
    refused = _refused(vol, (_A, 0))
    assert (refused.reason, refused.artifact_id, refused.current_version) == ("new_file_on_disk", _A, current)
    assert desk.commits() == []
    assert desk.on_disk(_A) == (then or b"theirs")


def test_one_file_at_a_version_that_moved_is_no_question_of_a_new_one(comparing: _Desk) -> None:
    comparing.file(_A)
    vol = comparing.volume()
    vol.read(_A)
    assert _refused(vol, (_A, 3)).reason == "version_mismatch"
    comparing.file(_A, b"edited outside")
    with pytest.raises(ViewWedged):
        _publish(vol, (_A, 1))


def test_one_untracked_file_that_another_agent_is_writing_keeps_that_reason(
    comparing: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    comparing.file(_UNTRACKED)
    vol = comparing.volume()
    vol.read(_UNTRACKED)
    _scripted(comparing, monkeypatch, "/hooks/post-edit-cas", lambda _answer: {"ok": False, "reason": "other_holder"})
    assert _refused(vol, (_UNTRACKED, 0)).reason == "other_holder"


def test_a_link_with_no_file_behind_it_is_not_taken_for_one(comparing: _Desk) -> None:
    """The path is the link's target, and there is none."""
    comparing.file(_A)
    (comparing.root / _N1).symlink_to(comparing.root / _N2)
    assert _publish(comparing.volume(), (_N1, 0)) == {_N2: 2}
    assert comparing.on_disk(_N2) == b"mine"


@pytest.mark.parametrize("folder_first", [True, False])
def test_a_file_inside_another_member_is_refused_before_anything_is_sent(folder_first: bool, comparing: _Desk) -> None:
    """The coordinator would record both, and no disk can hold them."""
    vol = comparing.volume()
    comparing.requests.clear()
    members = [("data/new", 0), ("data/new/below.txt", 0), ("data/new-er.txt", 0)]
    with pytest.raises(ValueError, match="cannot make data/new/below.txt"):
        _publish(vol, *(members if folder_first else members[::-1]))
    assert comparing.requests == []
    assert _publish(vol, members[0], members[2]) == {"data/new": 2, "data/new-er.txt": 2}


def test_one_new_file_is_text_as_the_files_of_a_larger_batch_are(comparing: _Desk) -> None:
    with pytest.raises(ValueError, match="of several files, or of a new one, requires UTF-8 text"):
        comparing.volume().atomic_publish([(_N1, 0, b"\xff\xfe")])
    assert not (comparing.root / _N1).exists()


def test_a_place_that_cannot_be_looked_at_is_no_free_place(comparing: _Desk) -> None:
    comparing.file(_A)
    vol = comparing.volume()
    comparing.requests.clear()
    with pytest.raises(NotADirectoryError):
        _publish(vol, (_N1, 0), (f"{_A}/below.txt", 0))
    assert comparing.requests == []


@pytest.mark.parametrize("at", [0, 1])
def test_a_file_the_coordinator_has_recorded_is_not_new(
    at: int, comparing: _Desk, elsewhere: Callable[[], CoherentVolume]
) -> None:
    """The second volume's own folder has no such file, so only the coordinator
    can say it. At version 1, which is what the first session registered, the
    file would have been taken for the one that session made."""
    first, second = elsewhere(), elsewhere()
    if at == 0:
        _publish(first, (_N1, 0), (_N2, 0))
        recorded = 2
    else:
        (first.root / "data").mkdir()
        (first.root / _N1).write_bytes(b"theirs")
        first.read(_N1)
        recorded = 1
    comparing.commits()
    refused = _refused(second, (_N1, 0), (_N2, 0))
    assert (refused.reason, refused.artifact_id, refused.current_version) == ("new_file_recorded", _N1, recorded)
    assert comparing.commits() == [], "refused before the commit"
    assert not (second.root / "data").exists()


def test_the_way_out_for_a_recorded_file_that_is_not_here_leads_to_a_landing(
    comparing: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The batch landed and its answer was lost, so no file was written. What the
    refusal of the second try says is followed step by step."""
    vol = comparing.volume()
    with monkeypatch.context() as losing:
        _scripted(comparing, losing, "/session/commit_all", lambda _answer: {"ok": False})
        with pytest.raises(CommitUnconfirmed):
            _publish(vol, (_N1, 0), (_N2, 0))
    assert not (comparing.root / _N1).exists()
    refused = _refused(vol, (_N1, 0), (_N2, 0))
    assert refused.reason == "new_file_recorded"
    assert "look for the file again" in str(refused)
    assert "Only if it is still missing and still to be made, write() it, read it, and publish" in str(refused)
    members = []
    for rel in (_N1, _N2):
        vol.write(rel, b"mine")
        members.append((rel, vol.read_with_version(rel)[1]))
    assert _publish(vol, *members) == {_N1: 4, _N2: 4}


def test_the_way_out_for_a_file_another_agent_is_making_keeps_what_that_agent_wrote(
    comparing: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The peer's batch is committed and its files are on their way to the disk:
    a write() of the same name on the spot would replace them."""
    vol, peer = comparing.volume(), comparing.volume()
    seen: list[str] = []

    def answered(answer: dict) -> dict:
        seen.append(_refused(vol, (_N1, 0), (_N2, 0)).reason)
        return answer

    with monkeypatch.context() as between:
        _scripted(comparing, between, "/session/commit_all", answered)
        peer.atomic_publish([(rel, 0, b"theirs") for rel in (_N1, _N2)])
    assert seen == ["new_file_recorded"]

    members = []
    for rel in (_N1, _N2):  # on disk now: the change is made on what a read returns
        data, version = vol.read_with_version(rel)
        assert data == b"theirs"
        members.append((rel, version, data + b" and mine"))
    assert vol.atomic_publish(members) == {_N1: 3, _N2: 3}
    assert comparing.on_disk(_N1) == b"theirs and mine"


def test_a_file_the_coordinator_does_not_track_is_refused(comparing: _Desk) -> None:
    vol = comparing.volume()
    refused = _refused(vol, (_N1, 0), (_UNTRACKED, 0))
    assert (refused.reason, refused.artifact_id) == ("new_file_untracked", _UNTRACKED)
    assert "have it tracked and publish the batch again, still at version 0, or leave it out" in str(refused)
    assert "read" not in str(refused), "there is nothing to read, and a read would give no other version"
    assert comparing.commits() == []
    assert not (comparing.root / _N1).exists()


def test_a_read_of_an_untracked_file_can_still_be_committed_alone_at_its_version(desk: _Desk) -> None:
    """A batch of one with a file that is there: as before, and no session."""
    desk.file(_UNTRACKED)
    vol = desk.volume()
    _data, version = vol.read_with_version(_UNTRACKED)
    desk.requests.clear()
    assert (version, _publish(vol, (_UNTRACKED, version))) == (0, {_UNTRACKED: 1})
    assert "/session/begin" not in _routes(desk)


def test_an_untracked_file_beside_another_is_refused_with_what_helps(comparing: _Desk) -> None:
    comparing.file(_A)
    comparing.file(_UNTRACKED)
    vol = comparing.volume()
    vol.read(_A)
    vol.read(_UNTRACKED)
    held = _held(vol, (_A, 1), (_UNTRACKED, 1))
    assert held.member_reason == "epoch_required"
    assert "does not track" in str(held)


def test_a_new_file_at_version_1_is_refused_and_told_of_version_0(comparing: _Desk) -> None:
    vol = comparing.volume()
    held = _held(vol, (_N1, 1), (_N2, 1))
    assert held.member_reason == "epoch_required"
    assert "version 0" in str(held)
    assert _publish(vol, (_N1, 0), (_N2, 0)) == {_N1: 2, _N2: 2}


@pytest.mark.parametrize("new_files", [None, [], {}, {_N1: "new"}, {_N1: "new", _N2: "perhaps"}, {_N1: "new", _N2: 1}],
                         ids=["no key", "a list", "empty", "one of two", "another word", "no text"])
def test_a_coordinator_that_does_not_say_whether_a_file_is_new_gets_no_commit(
    new_files: object, comparing: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An earlier release opens the session all the same."""

    def silent(answer: dict) -> dict:
        rest = {key: value for key, value in answer.items() if key != "new_files"}
        return rest if new_files is None else {**rest, "new_files": new_files}

    vol = comparing.volume()
    _scripted(comparing, monkeypatch, "/session/begin", silent)
    refused = _refused(vol, (_N1, 0), (_N2, 0))
    assert refused.reason == "new_file_unchecked"
    assert comparing.commits() == []


# --- somebody else is at it -----------------------------------------------------------------


def _between_begin_and_commit(desk: _Desk, monkeypatch: pytest.MonkeyPatch, act: Callable[[], object]) -> None:
    seen: list[bool] = []

    def answered(answer: dict) -> dict:
        if not seen:  # what is done here may open a session of its own
            seen.append(True)
            act()
        return answer

    _scripted(desk, monkeypatch, "/session/begin", answered)


def _a_batch(peer: CoherentVolume) -> object:
    return _publish(peer, (_N1, 0), (_N2, 0))


def _a_first_read(peer: CoherentVolume) -> object:
    (peer.root / "data").mkdir()
    (peer.root / _N2).write_bytes(b"theirs")
    return peer.read(_N2)


def _an_open_edit(peer: CoherentVolume) -> object:
    return peer._post("/hooks/pre-edit", {"session_id": peer.session_id, "path": _N2})  # noqa: SLF001


@pytest.mark.parametrize(("act", "reason", "current"), [
    (_a_batch, "version_mismatch", 2), (_a_first_read, "version_mismatch", 1), (_an_open_edit, "other_holder", 1),
], ids=["a batch", "a first read", "an open edit"])
def test_a_file_made_between_the_session_and_the_commit_holds_the_batch(
    act: Callable[[CoherentVolume], Any], reason: str, current: int,
    comparing: _Desk, elsewhere: Callable[[], CoherentVolume], monkeypatch: pytest.MonkeyPatch,
) -> None:
    vol, peer = elsewhere(), elsewhere()
    _between_begin_and_commit(comparing, monkeypatch, lambda: act(peer))
    held = _held(vol, (_N1, 0), (_N2, 0))
    assert (held.member_reason, held.expected_version, held.current_version) == (reason, 0, current)
    assert "expected to be new" in str(held)
    assert not (vol.root / "data").exists()


def test_a_store_put_back_without_the_files_is_caught_by_the_file_that_is_here(
    comparing: _Desk, elsewhere: Callable[[], CoherentVolume]
) -> None:
    """The coordinator knows nothing of a file it lost, so the look at the own
    folder decides. A folder that lacks it too is not told: a stated limit."""
    comparing.file(_N1, b"from before")
    assert _refused(comparing.volume(), (_N1, 0), (_N2, 0)).reason == "new_file_on_disk"
    assert _publish(elsewhere(), (_N1, 0), (_N2, 0)) == {_N1: 2, _N2: 2}
    assert comparing.on_disk(_N1) == b"from before"


def test_an_existing_file_at_the_version_it_was_read_is_no_new_one(comparing: _Desk) -> None:
    comparing.file(_A)
    comparing.file(_B)
    vol = comparing.volume()
    vol.read(_A)
    vol.read(_B)
    comparing.requests.clear()
    assert _publish(vol, (_A, 1), (_B, 1)) == {_A: 2, _B: 2}
    begin = next(request for request in comparing.requests if request.route == "/session/begin")
    assert "must_be_new" not in begin.body and "new_files" not in begin.answer
    (commit,) = comparing.commits()
    assert all(set(write) == {"path", "content"} for write in commit["writes"])
