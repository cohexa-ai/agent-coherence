# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""An effect begin refuses an input whose bytes were not the content of the
version it names, from a volume and over raw HTTP.

Real volumes and raw HTTP callers against a real coordinator serving in this
process. The tests at the end of each part pin what a begin does not see, as
the guide lists it.
"""

from __future__ import annotations

import hashlib
import threading
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

import ccs.adapters.claude_code.coordinator_server as server_module
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.basis import BasisMember, EffectBasisMember
from ccs.core.exceptions import StaleView
from ccs.core.types import EffectBeginAdmitted, EffectBeginRefused
from ccs.core.unconfirmed_reads import UnconfirmedReads, unconfirmed_registration
from tests.test_claude_code_coordinator_server import _claimed, _Client

FILE = "data/y.md"
DIGEST = hashlib.sha256(b"payload").hexdigest()
CFG = LifecycleConfig(idle_shutdown_sec=0, sweep_interval_sec=0.1, port_file_retry_attempts=20,
                      port_file_retry_interval_sec=0.05, connect_retry_attempts=10, connect_retry_interval_sec=0.05)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# -- the memory itself --------------------------------------------------------


def test_a_mark_outlives_a_confirmed_read_until_a_begin_was_refused_for_it() -> None:
    reads, sent = UnconfirmedReads(), unconfirmed_registration()
    reads.note("p", 2, differs=True, confirmed=False)
    reads.note("p", 2, differs=False, confirmed=True)
    assert reads.names("p", 2) and not reads.names("p", 3) and not reads.names("q", 2)
    for registration in (None, str(uuid.uuid4())):
        reads.refused("p", 2, registration)
        reads.note("p", 2, differs=False, confirmed=True)
        assert reads.names("p", 2), "refused for something else"
    reads.refused("p", 2, sent)
    assert reads.names("p", 2)
    reads.note("p", 2, differs=False, confirmed=False)
    assert reads.names("p", 2)
    reads.note("p", 2, differs=True, confirmed=False)
    reads.note("p", 2, differs=False, confirmed=True)
    assert reads.names("p", 2), "other bytes were read again after the refusal"
    reads.refused("p", 2, sent)
    reads.note("p", 2, differs=False, confirmed=True)
    assert not reads.names("p", 2)


def test_an_unconfirmed_registration_is_new_each_time_and_never_a_rows() -> None:
    minted = {unconfirmed_registration() for _ in range(1000)}
    assert len(minted) == 1000
    assert all(uuid.UUID(value).version is None and value.startswith("00000000-0000-0000-") for value in minted)


# -- from a volume ------------------------------------------------------------


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / "data").mkdir()
    (tmp_path / FILE).write_bytes(b"base\n")
    return tmp_path


@pytest.fixture
def vol(root: Path) -> Iterator[CoherentVolume]:
    volume = CoherentVolume(root, managed=("data/**",), config=CFG)
    try:
        yield volume
    finally:
        volume.close()
        stop_coordinator(root)


def _recipe(volume: CoherentVolume, observe: bool = True) -> tuple[bytes, EffectBasisMember]:
    data, version, generation = volume.read_with_version_generation(FILE, observe=observe, want_registration=True)
    return data, EffectBasisMember(
        FILE, version, owner_generation=generation, registration=volume.last_read_registration)


def _verification(volume: CoherentVolume) -> tuple[bytes, EffectBasisMember]:
    return _recipe(volume, observe=False)


def _generation_only(volume: CoherentVolume) -> tuple[bytes, EffectBasisMember]:
    data, version, generation = volume.read_with_version_generation(FILE)
    return data, EffectBasisMember(FILE, version, owner_generation=generation)


def _version_only(volume: CoherentVolume) -> tuple[bytes, EffectBasisMember]:
    data, version = volume.read_with_version(FILE)
    return data, EffectBasisMember(FILE, version)


def _begin(volume: CoherentVolume, member: EffectBasisMember, key: str = "k"):
    return volume.effect_begin(key, payload_digest=DIGEST, basis_members=[member])


def _write_then_edit_outside(root: Path, volume: CoherentVolume) -> None:
    volume.read(FILE)
    volume.write(FILE, b"mine\n")
    (root / FILE).write_bytes(b"outside\n")


@pytest.fixture(params=["this-coordinator", "a-coordinator-that-remembers-nothing"])
def coordinator_kind(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """The second stands in for a released coordinator, or one that restarted
    since the read: it keeps no marks and reports the row's own registration."""
    if request.param != "this-coordinator":
        monkeypatch.setattr(CoordinatorHTTPServer, "is_unconfirmed_read", lambda *a: False)
        real = server_module._reported_registration
        monkeypatch.setattr(server_module, "_reported_registration", lambda row, _hash: real(row, None))
    return request.param


@pytest.mark.parametrize("read", [_recipe, _verification, _generation_only, _version_only])
def test_a_begin_refuses_bytes_that_were_not_the_version_and_records_nothing(
    root: Path, vol: CoherentVolume, coordinator_kind: str, read: Callable
) -> None:
    _write_then_edit_outside(root, vol)
    data, member = read(vol)
    assert (data, member.version, member.owner_generation) == (b"outside\n", 2, None)

    assert _begin(vol, member) == EffectBeginRefused("effect_basis_stale", stale_members=(member,))
    assert vol.get_effect_record("k") is None
    assert isinstance(_begin(vol, member), EffectBeginRefused), "the same begin again, with no read between"


@pytest.mark.parametrize("read", [_recipe, _version_only])
def test_a_recorded_key_still_answers_by_its_record(root: Path, vol: CoherentVolume, read: Callable) -> None:
    assert isinstance(_begin(vol, _recipe(vol)[1]), EffectBeginAdmitted)
    _write_then_edit_outside(root, vol)
    again = _begin(vol, read(vol)[1])
    assert (again.reason, again.record.state) == ("effect_outcome_unknown", "unknown")


def test_a_read_for_basis_member_is_admitted_after_an_unconfirmed_read(root: Path, vol: CoherentVolume) -> None:
    _write_then_edit_outside(root, vol)
    for read in (_recipe, _version_only):
        read(vol)
    with pytest.raises(StaleView) as refused:
        vol.read_for_basis(FILE)
    assert refused.value.reason == "split_pair"
    (root / FILE).write_bytes(b"mine\n")
    _data, member = vol.read_for_basis(FILE)
    assert isinstance(_begin(vol, EffectBasisMember(**member.to_wire())), EffectBeginAdmitted)


def test_a_version_only_member_is_refused_once_more_after_the_file_is_put_back_then_admitted(
    root: Path, vol: CoherentVolume
) -> None:
    """The first read's bytes may still be what the caller decided on, so a
    later clean read does not clear them; reading again after the refusal does."""
    _write_then_edit_outside(root, vol)
    _data, decided_from = _version_only(vol)
    (root / FILE).write_bytes(b"mine\n")
    assert vol.read(FILE) == b"mine\n"
    assert isinstance(_begin(vol, decided_from), EffectBeginRefused)
    data, member = _version_only(vol)
    assert data == b"mine\n" and isinstance(_begin(vol, member), EffectBeginAdmitted)


def test_a_plain_read_of_other_bytes_counts_and_a_verification_read_does_not_clear_it(
    root: Path, vol: CoherentVolume, coordinator_kind: str
) -> None:
    vol.read(FILE)
    vol.write(FILE, b"mine\n")
    _data, member = _version_only(vol)
    (root / FILE).write_bytes(b"outside\n")
    assert vol.read(FILE) == b"outside\n"
    assert isinstance(_begin(vol, member), EffectBeginRefused)
    (root / FILE).write_bytes(b"mine\n")
    assert _verification(vol)[0] == b"mine\n"
    assert isinstance(_begin(vol, member), EffectBeginRefused), "a verification read's bytes are not used"
    assert vol.read(FILE) == b"mine\n"
    assert isinstance(_begin(vol, member), EffectBeginAdmitted)


def test_the_volumes_own_commit_after_an_unconfirmed_read_is_admitted(root: Path, vol: CoherentVolume) -> None:
    _write_then_edit_outside(root, vol)
    _version_only(vol)
    vol.write(FILE, vol.reacquire(FILE))
    assert isinstance(_begin(vol, _version_only(vol)[1]), EffectBeginAdmitted)


def test_a_basis_check_holds_a_member_built_by_hand_from_an_unconfirmed_read(
    root: Path, vol: CoherentVolume
) -> None:
    _write_then_edit_outside(root, vol)
    _data, member = _recipe(vol)
    by_hand = BasisMember(FILE, member.version, member.registration)
    answer = vol.check_basis([by_hand])
    assert (answer.answer, answer.recovery) == ("hold", "rederive")
    assert [moved.reason for moved in answer.moved] == ["basis_member_replaced"]
    (root / "data/out.md").write_bytes(b"out\n")
    _data, version = vol.read_with_version("data/out.md")
    held = vol.commit_if_basis([by_hand], "data/out.md", version, b"decided\n")
    assert held.answer == "hold" and (root / "data/out.md").read_bytes() == b"out\n"


def test_every_unconfirmed_input_of_a_full_basis_is_listed_and_a_sound_one_is_not(
    root: Path, vol: CoherentVolume
) -> None:
    """A basis may name one registration only once, so 64 such reads need 64."""
    names = [f"data/{number:02}.md" for number in range(64)]

    def member(name: str) -> EffectBasisMember:
        # Edited and read right after its own commit: a managed file's edit is
        # returned only for a few seconds, however long 64 of them take.
        (root / name).write_bytes(b"base\n")
        vol.read(name)
        vol.write(name, b"mine\n")
        if name != names[0]:
            (root / name).write_bytes(b"outside\n")
        _data, version, generation = vol.read_with_version_generation(name, want_registration=True)
        return EffectBasisMember(
            name, version, owner_generation=generation, registration=vol.last_read_registration)

    members = [member(name) for name in names]
    outcome = vol.effect_begin("k", payload_digest=DIGEST, basis_members=members)
    assert outcome == EffectBeginRefused("effect_basis_stale", stale_members=tuple(members[1:]))


def test_the_same_file_under_another_name_is_refused_too(root: Path, vol: CoherentVolume) -> None:
    _write_then_edit_outside(root, vol)
    (root / "data/link.md").symlink_to("y.md")
    _data, version = vol.read_with_version("data/link.md")
    assert isinstance(_begin(vol, EffectBasisMember(FILE, version)), EffectBeginRefused)


@pytest.mark.parametrize("way_back", ["commit it", "undo it"])
def test_the_ways_back_the_guide_gives_admit_the_file_again(
    root: Path, vol: CoherentVolume, way_back: str
) -> None:
    _write_then_edit_outside(root, vol)
    for _ in range(3):
        assert isinstance(_begin(vol, _recipe(vol)[1]), EffectBeginRefused), "reading again does not help"
    if way_back == "commit it":
        vol.write(FILE, b"outside\n")
    else:
        (root / FILE).write_bytes(b"mine\n")
    assert isinstance(_begin(vol, _recipe(vol)[1]), EffectBeginAdmitted)


def _run_the_guides_checked_begin(volume: CoherentVolume, path: str = FILE) -> object:
    """The guide's code block, as printed. ``None`` when its check held."""
    text = (Path(__file__).resolve().parents[1] / "docs/guide.md").read_text(encoding="utf-8")
    (block,) = [part.split("```")[0] for part in text.split("```python\n")[1:] if "volume.check_basis([used])" in part]
    names: dict = {"volume": volume, "path": path, "key": "k", "payload_digest": DIGEST}
    exec(compile(block, "guide", "exec"), names)
    return names.get("outcome")


def test_the_guides_checked_begin_holds_for_other_bytes_and_admits_the_right_ones(
    root: Path, vol: CoherentVolume
) -> None:
    _write_then_edit_outside(root, vol)
    assert _run_the_guides_checked_begin(vol) is None
    (root / FILE).write_bytes(b"mine\n")
    assert isinstance(_run_the_guides_checked_begin(vol), EffectBeginAdmitted)


def test_a_checked_begin_settles_a_read_with_no_generation(root: Path, vol: CoherentVolume) -> None:
    peer = CoherentVolume(root, managed=("data/**",), config=CFG)
    try:
        vol.read(FILE)
        peer.read(FILE)
        peer.write(FILE, b"peer\n")
        data, _version, generation = vol.read_with_version_generation(FILE)
        assert (data, generation) == (b"peer\n", None)
        assert isinstance(_run_the_guides_checked_begin(vol), EffectBeginAdmitted)
    finally:
        peer.close()


def test_a_checked_begin_takes_the_files_own_path(root: Path, vol: CoherentVolume) -> None:
    vol.read(FILE)
    link = root / "data" / "link.md"
    link.symlink_to(root / FILE)
    assert _run_the_guides_checked_begin(vol, "data/link.md") is None
    with pytest.raises(ValueError, match="relative"):
        _run_the_guides_checked_begin(vol, str(root / FILE))
    _data, member = vol.read_for_basis("data/link.md")
    assert member.path == FILE and vol.check_basis([member]).answer == "proceed"
    assert isinstance(_run_the_guides_checked_begin(vol), EffectBeginAdmitted)


def test_a_refusal_for_another_reason_does_not_clear_the_way(
    root: Path, vol: CoherentVolume, coordinator_kind: str
) -> None:
    """A sound member of the same version, refused because the volume gave its
    grant back, says nothing about the read of other bytes."""
    vol.read(FILE)
    vol.write(FILE, b"mine\n")
    _data, sound = _recipe(vol)
    vol.release(FILE)
    (root / FILE).write_bytes(b"outside\n")
    data, other_bytes = _version_only(vol)
    assert data == b"outside\n" and other_bytes.version == sound.version
    assert isinstance(_begin(vol, sound), EffectBeginRefused)
    (root / FILE).write_bytes(b"mine\n")
    assert vol.read(FILE) == b"mine\n"
    assert isinstance(_begin(vol, other_bytes), EffectBeginRefused)


def test_a_read_that_did_not_ask_reports_no_registration(root: Path, vol: CoherentVolume) -> None:
    _write_then_edit_outside(root, vol)
    assert _generation_only(vol)[0] == b"outside\n"
    assert vol.last_read_registration is None


@pytest.mark.parametrize("spelled", [str.upper, "{}\n".format], ids=["upper-case", "newline"])
def test_a_version_recorded_with_another_spelling_of_the_hash_reads_as_its_content(
    root: Path, vol: CoherentVolume, spelled: Callable[[str], str]
) -> None:
    """The hook routes record a hash as sent. Compared as text, every read of
    such a version would look like other bytes, and no reading again would
    clear it."""
    peer = CoherentVolume(root, managed=("data/**",), config=CFG)
    try:
        peer.read(FILE)
        body = {"session_id": peer._session_id, "path": FILE, "expected_version": 1}
        (root / FILE).write_bytes(b"peer\n")
        assert peer._post("/hooks/post-edit-cas", {**body, "content_hash": spelled(_sha(b"peer\n"))})["ok"]
        for read in (_recipe, _version_only):
            data, member = read(vol)
            assert (data, member.version) == (b"peer\n", 2)
            assert isinstance(_begin(vol, member, key=read.__name__), EffectBeginAdmitted)
        assert vol.read_for_basis(FILE)[1].version == 2
    finally:
        peer.close()


def test_a_begin_does_not_see_a_member_with_the_registration_of_another_read(
    root: Path, vol: CoherentVolume
) -> None:
    _write_then_edit_outside(root, vol)
    (root / FILE).write_bytes(b"mine\n")
    _data, sound = _recipe(vol)
    (root / FILE).write_bytes(b"outside\n")
    _data, other_bytes = _version_only(vol)
    mixed = EffectBasisMember(FILE, other_bytes.version, registration=sound.registration)
    assert isinstance(_begin(vol, other_bytes, key="as read"), EffectBeginRefused)
    assert isinstance(_begin(vol, mixed), EffectBeginAdmitted)


def test_a_begin_does_not_see_bytes_that_no_read_of_the_volume_returned(root: Path, vol: CoherentVolume) -> None:
    _data, member = _recipe(vol)
    (root / FILE).write_bytes(b"outside\n")
    assert (root / FILE).read_bytes() != _data
    assert isinstance(_begin(vol, member), EffectBeginAdmitted)


def test_a_begin_does_not_see_a_member_with_no_registration_from_another_volume(
    root: Path, vol: CoherentVolume
) -> None:
    _write_then_edit_outside(root, vol)
    _data, with_registration = _recipe(vol)
    _data, without = _version_only(vol)
    other = CoherentVolume(root, managed=("data/**",), config=CFG)
    try:
        assert isinstance(_begin(other, with_registration), EffectBeginRefused)
        assert isinstance(_begin(other, without), EffectBeginAdmitted)
    finally:
        other.close()


def test_a_begin_does_not_see_a_file_with_no_recorded_content_and_the_checked_begin_holds(
    root: Path, vol: CoherentVolume
) -> None:
    first = CoherentVolume(root, managed=("data/**",), config=CFG)
    edit = {"session_id": first._session_id, "path": FILE}
    first._post("/hooks/pre-edit", edit)
    first._post("/hooks/post-edit", {**edit, "content_hash": None, "success": False})
    first.close()
    _data, member = _recipe(vol)
    assert member.registration is None
    assert _run_the_guides_checked_begin(vol) is None
    assert isinstance(_begin(vol, member), EffectBeginAdmitted)


# -- over raw HTTP ------------------------------------------------------------


class _Desk:
    def __init__(self, server: CoordinatorHTTPServer) -> None:
        secret = load_secret(server.coordinator_root)
        assert secret is not None
        self.server = server
        self.client = _Client("127.0.0.1", server.port, secret)

    def post(self, who, route: str, **fields) -> dict:
        status, answer = self.client.post(route, {"session_id": who.sid, **fields}, principal=who.principal)
        assert status == 200, answer
        return answer

    def read(self, who, data: bytes, path: str = FILE, **fields) -> dict:
        return self.post(who, "/hooks/pre-read", path=path, content_hash=_sha(data), **fields)

    def begin(self, who, member: dict, key: str = "k") -> dict:
        return self.post(who, "/hooks/effect-begin", key=key, payload_digest=DIGEST, basis=[member])


@pytest.fixture
def desk(root: Path) -> Iterator[_Desk]:
    coherence = root / ".coherence"
    coherence.mkdir()
    (coherence / "tracked.yaml").write_text("- data/**\n- strict/**\n")
    (coherence / "strict_mode.yaml").write_text("- strict/**\n")
    (root / "strict").mkdir()
    (root / "strict/s.md").write_bytes(b"base\n")
    server = _serve(root)
    try:
        yield _Desk(server)
    finally:
        server.shutdown()


def _serve(root: Path) -> CoordinatorHTTPServer:
    server = CoordinatorHTTPServer(root, port=0, instance_id="unconfirmed-reads")
    server.serve_in_thread()
    return server


def _fresh(desk: _Desk):
    who = _claimed(desk.client)
    desk.read(who, b"base\n")
    return who, FILE


def _new_session(desk: _Desk):
    desk.read(_claimed(desk.client), b"base\n")
    return _claimed(desk.client), FILE


def _strict_own_commit(desk: _Desk):
    who, path = _claimed(desk.client), "strict/s.md"
    desk.read(who, b"base\n", path)
    assert desk.post(who, "/hooks/post-edit-cas", path=path, expected_version=1, content_hash=_sha(b"mine\n"))["ok"]
    return who, path


def _strict_denied(desk: _Desk):
    desk.read(_claimed(desk.client), b"base\n", "strict/s.md")
    return _claimed(desk.client), "strict/s.md"


OPT_INS = [{}, {"want_owner_generation": True}, {"want_registration": True},
           {"want_owner_generation": True, "want_registration": True}]


@pytest.mark.parametrize("opt_in", OPT_INS, ids=lambda o: "+".join(o) or "none")
@pytest.mark.parametrize("shape", [_fresh, _new_session, _strict_own_commit, _strict_denied])
def test_a_begin_over_http_refuses_what_a_flagged_answer_gave(desk: _Desk, shape: Callable, opt_in: dict) -> None:
    who, path = shape(desk)
    answer = desk.read(who, b"outside\n", path, **opt_in)
    assert answer.get("hash_differs") or answer["summary"]["hash_differs"], answer
    member = {"path": path, "version": answer.get("version") or answer["summary"]["current_version"]}
    member |= {k: answer[k] for k in ("owner_generation", "registration") if k in answer}

    refused = desk.begin(who, member)

    assert (refused["ok"], refused["reason"], refused["record"]) == (False, "effect_basis_stale", None)
    as_sent = {"owner_generation": None, "registration": None, "name_kind": "file", **member}
    assert refused["stale_members"] == [as_sent]
    assert desk.post(who, "/hooks/effect-record", key="k")["reason"] == "effect_not_found"


def test_a_flagged_answers_registration_is_refused_for_any_session(desk: _Desk) -> None:
    who, path = _fresh(desk)
    answer = desk.read(who, b"outside\n", want_registration=True)
    other = _claimed(desk.client)
    member = {"path": path, "version": 1, "registration": answer["registration"]}
    assert desk.begin(other, member)["reason"] == "effect_basis_stale"
    assert desk.begin(other, {"path": path, "version": 1})["ok"], "a session's marks are its own"


def test_reading_the_content_after_a_refusal_admits_the_version_again(desk: _Desk) -> None:
    who, path = _fresh(desk)
    member = {"path": path, "version": 1}
    desk.read(who, b"outside\n")
    desk.read(who, b"base\n")
    assert not desk.begin(who, member)["ok"]
    desk.read(who, b"base\n", verify_only=True)
    assert not desk.begin(who, member)["ok"], "a verification read is not a read again"
    desk.read(who, b"base\n")
    assert desk.begin(who, member)["ok"]


def test_a_volume_and_its_coordinator_refuse_once_between_them(root: Path, vol: CoherentVolume) -> None:
    """Both keep a mark for the same read; the caller must not be refused once
    for each."""
    _write_then_edit_outside(root, vol)
    _version_only(vol)
    (root / FILE).write_bytes(b"mine\n")
    outcomes = [type(_begin(vol, _version_only(vol)[1])) for _ in range(2)]
    assert outcomes == [EffectBeginRefused, EffectBeginAdmitted]


def _upper(desk, who, data):
    return desk.post(who, "/hooks/pre-read", path=FILE, content_hash=_sha(data).upper(), want_registration=True)


def test_a_hash_in_the_other_case_is_the_same_bytes(desk):
    who, _ = _fresh(desk)
    answer = _upper(desk, who, b"base\n")
    assert "hash_differs" not in answer and uuid.UUID(answer["registration"]).version == 4
    desk.post(who, "/hooks/pre-read", path=FILE, content_hash=_sha(b"base\n") + "\n")
    assert desk.begin(who, {"path": FILE, "version": 1})["ok"]
    assert "hash_differs" in _upper(desk, who, b"outside\n")
    assert not desk.begin(who, {"path": FILE, "version": 1}, key="other bytes")["ok"]


def test_a_row_that_records_no_content_leaves_no_mark(desk):
    writer, _ = _fresh(desk)
    assert desk.post(writer, "/hooks/post-edit-cas", path=FILE, expected_version=1, content_hash="f" * 64)["ok"]
    reader = _claimed(desk.client)
    answer = desk.read(reader, b"base\n", want_registration=True)
    assert answer["summary"]["hash_differs"] and answer["registration"] is None
    assert desk.begin(reader, {"path": FILE, "version": 2})["ok"]


def test_a_flagged_answer_is_refused_after_the_version_moved_and_the_file_was_read_again(desk: _Desk) -> None:
    who, path = _fresh(desk)
    desk.read(who, b"outside\n")
    peer = _claimed(desk.client)
    desk.read(peer, b"base\n")
    assert desk.post(peer, "/hooks/post-edit-cas", path=path, expected_version=1, content_hash=_sha(b"peer\n"))["ok"]
    answer = desk.read(who, b"outside\n", want_registration=True)
    member = {"path": path, "version": answer["summary"]["current_version"]}
    assert member["version"] == 2 and not desk.begin(who, member)["ok"]
    assert not desk.begin(who, {**member, "registration": answer["registration"]})["ok"]


def test_a_read_that_finishes_late_does_not_replace_a_newer_mark(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One read is held between its look at version 1 and its note, while a peer
    commits version 2 and the session reads other bytes at it."""
    who, path = _fresh(desk)
    looked, go_on = threading.Event(), threading.Event()
    real = server_module.decide_tracked_read

    def hold_the_first(*args, **kwargs):
        decision = real(*args, **kwargs)
        if not looked.is_set():
            looked.set()
            assert go_on.wait(30)
        return decision

    monkeypatch.setattr(server_module, "decide_tracked_read", hold_the_first)
    late = threading.Thread(target=desk.read, args=(who, b"outside\n"))
    late.start()
    try:
        assert looked.wait(30)
        peer = _claimed(desk.client)
        desk.read(peer, b"base\n")
        assert desk.post(peer, "/hooks/post-edit-cas", path=path, expected_version=1, content_hash=_sha(b"p\n"))["ok"]
        assert desk.read(who, b"outside\n")["summary"]["hash_differs"]
    finally:
        go_on.set()
        late.join(30)
    assert not late.is_alive()
    assert desk.begin(who, {"path": path, "version": 2})["reason"] == "effect_basis_stale"


def test_a_refusal_for_a_moved_generation_does_not_clear_the_way(desk: _Desk) -> None:
    who, path = _fresh(desk)
    sound = desk.read(who, b"base\n", want_owner_generation=True, want_registration=True)
    desk.read(who, b"outside\n")
    peer = _claimed(desk.client)
    desk.read(peer, b"base\n")
    desk.post(peer, "/hooks/pre-edit", path=path)
    desk.post(peer, "/hooks/session-stop")
    member = {"path": path, "version": 1}
    held = {**member, "owner_generation": sound["owner_generation"], "registration": sound["registration"]}
    assert desk.begin(who, held)["reason"] == "effect_basis_stale"
    desk.read(who, b"base\n")
    assert desk.begin(who, member)["reason"] == "effect_basis_stale"


def test_an_answer_from_the_keys_record_does_not_clear_the_way(desk: _Desk) -> None:
    who, path = _fresh(desk)
    member = {"path": path, "version": 1}
    assert desk.begin(who, member, key="old")["ok"]
    desk.read(who, b"outside\n")
    assert desk.begin(who, member, key="old")["reason"] == "effect_outcome_unknown"
    desk.read(who, b"base\n")
    assert desk.begin(who, member, key="new")["reason"] == "effect_basis_stale"


def test_a_subagents_read_of_other_bytes_counts_for_its_session(desk: _Desk) -> None:
    who, path = _fresh(desk)
    desk.read(who, b"outside\n", agent_id="sub-1")
    assert desk.begin(who, {"path": path, "version": 1})["reason"] == "effect_basis_stale"


def test_a_read_that_sent_no_hash_neither_marks_nor_clears(desk: _Desk) -> None:
    who, path = _fresh(desk)
    member = {"path": path, "version": 1}
    desk.post(who, "/hooks/pre-read", path=path)
    desk.read(who, b"outside\n")
    assert not desk.begin(who, member)["ok"]
    desk.post(who, "/hooks/pre-read", path=path)
    assert not desk.begin(who, member)["ok"]

    other = _claimed(desk.client)
    desk.post(other, "/hooks/pre-read", path=path)
    assert desk.begin(other, member)["ok"], "a read that sent no hash was compared with nothing"


def test_a_restarted_coordinator_still_refuses_the_registration_and_forgets_the_rest(root: Path, desk: _Desk) -> None:
    who, path = _fresh(desk)
    answer = desk.read(who, b"outside\n", want_registration=True)
    desk.server.shutdown()
    again = _serve(root)
    try:
        later = _Desk(again)
        member = {"path": path, "version": 1}
        assert not later.begin(who, {**member, "registration": answer["registration"]})["ok"]
        assert later.begin(who, member)["ok"]
    finally:
        again.shutdown()
