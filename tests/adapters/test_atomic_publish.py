# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents
"""CoherentVolume.atomic_publish — SB-18 all-or-nothing multi-artifact publish.

Real-coordinator two-writer tests (the ``_pair`` + fixed-stale-buffer shape from
test_coherent_volume.py). The load-bearing property: either every member of the
write-set lands or none does, and a torn intermediate is never on disk.
"""
from __future__ import annotations

import traceback
import warnings
from collections.abc import Callable
from pathlib import Path

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.adapters.claude_code.lifecycle import (
    LifecycleConfig,
    stop_coordinator,
)
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli._coherence_client import CoordinatorEndpoint, CoordinatorUnavailable
from ccs.core.exceptions import (
    COMMIT_UNCONFIRMED_REASON,
    CasVersionConflict,
    CoherenceDegradedWarning,
    CoherenceError,
    CommitUnconfirmed,
    CoordinatorUnreachable,
    PublishMaterializationError,
    StaleView,
    ViewWedged,
)
from tests.coordinator_helpers import ANSWERED_TEXT, answer_with_status, recorded_version, serve_in_process
from tests.loopback_helpers import refused_endpoint


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=1.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


def _seed(tmp_path: Path, rel: str, content: bytes) -> Path:
    target = tmp_path / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return target


def _pair(tmp_path: Path, cfg: LifecycleConfig) -> tuple[CoherentVolume, CoherentVolume]:
    vol_a = CoherentVolume(tmp_path, managed=("data/**",), config=cfg)
    vol_b = CoherentVolume(tmp_path, managed=("data/**",), config=cfg)
    return vol_a, vol_b


# ----------------------------------------------------------------------
# Happy path — every member lands atomically, versions returned
# ----------------------------------------------------------------------


def test_multi_publish_writes_every_member(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        versions = vol_a.atomic_publish(
            [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
        )
        assert versions == {"data/a.txt": 2, "data/b.txt": 2}
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v2"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v2"
    finally:
        stop_coordinator(tmp_path)


def test_single_publish_uses_standalone_and_returns_version(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A size-1 write-set takes the standalone CAS path (no session) and still
    returns the new version keyed by path."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        versions = vol_a.atomic_publish([("data/a.txt", 1, b"a-v2")])
        assert versions == {"data/a.txt": 2}
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v2"
    finally:
        stop_coordinator(tmp_path)


def test_str_and_bytes_content_both_publish(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        vol_a.atomic_publish([("data/a.txt", 1, "a-v2"), ("data/b.txt", 1, b"b-v2")])
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v2"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v2"
    finally:
        stop_coordinator(tmp_path)


# ----------------------------------------------------------------------
# All-or-nothing — one moved member holds the WHOLE publish, zero mutation
# ----------------------------------------------------------------------


def test_one_moved_member_holds_whole_batch_zero_files_written(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A peer moves ONE member before the publish opens its session → the caller's
    view is stale at capture → the WHOLE publish is held and NEITHER file is
    written (the batch fixed-stale-buffer shape)."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, vol_b = _pair(tmp_path, fast_cfg)
    try:
        vol_b.write_cas_at("data/b.txt", 1, b"b-peer")  # b -> v2, a stays v1
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-peer"

        with pytest.raises(CasVersionConflict):
            vol_a.atomic_publish(
                [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
            )
        # ALL-OR-NOTHING: the passing member a was NOT written; b holds the peer's.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-peer"
    finally:
        stop_coordinator(tmp_path)


def test_peer_commit_inside_capture_commit_window_is_held(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The widened-window race: a peer commits a member AFTER the cut is pinned but
    BEFORE session/commit_all. The pinned comparand version-mismatches at the
    registry → HELD (StaleView), and NO file is written."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, vol_b = _pair(tmp_path, fast_cfg)
    try:
        real_post = vol_a._post

        def racing_post(endpoint_path: str, payload: dict):
            # Land a peer commit on b.txt in the window between begin (cut pinned)
            # and commit_all — the exact race the session path is exposed to.
            if endpoint_path == "/session/commit_all":
                vol_b.write_cas_at("data/b.txt", 1, b"b-peer-raced")
            return real_post(endpoint_path, payload)

        vol_a._post = racing_post
        with pytest.raises(StaleView):
            vol_a.atomic_publish(
                [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
            )
        # All-or-nothing: neither file written; b holds the peer's raced bytes.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-peer-raced"
    finally:
        stop_coordinator(tmp_path)


def test_single_publish_stale_raises_cas_conflict(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    _seed(tmp_path, "data/a.txt", b"a-v1")
    vol_a, vol_b = _pair(tmp_path, fast_cfg)
    try:
        vol_b.write_cas_at("data/a.txt", 1, b"a-peer")  # a -> v2
        with pytest.raises(CasVersionConflict):
            vol_a.atomic_publish([("data/a.txt", 1, b"a-v2")])
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-peer"  # not clobbered
    finally:
        stop_coordinator(tmp_path)


# ----------------------------------------------------------------------
# Recovery — reacquire + re-read fresh versions, then re-publish succeeds
# ----------------------------------------------------------------------


def test_publish_recovers_after_hold(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, vol_b = _pair(tmp_path, fast_cfg)
    try:
        vol_b.write_cas_at("data/b.txt", 1, b"b-peer")  # b -> v2
        with pytest.raises(CasVersionConflict):
            vol_a.atomic_publish(
                [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
            )
        # Recover: re-read the fresh versions, then re-publish against them.
        _a_bytes, a_ver = vol_a.read_with_version("data/a.txt")
        _b_bytes, b_ver = vol_a.read_with_version("data/b.txt")
        versions = vol_a.atomic_publish(
            [("data/a.txt", a_ver, b"a-final"), ("data/b.txt", b_ver, b"b-final")]
        )
        assert versions == {"data/a.txt": a_ver + 1, "data/b.txt": b_ver + 1}
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-final"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-final"
    finally:
        stop_coordinator(tmp_path)


def test_multi_publish_after_writing_a_member_on_the_same_volume_publishes(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A successful write() leaves the volume holding that member's MODIFIED grant,
    and the publish starts as a fresh identity, to which that grant is foreign: the
    batch was HELD as a peer conflict at the current versions with no peer
    anywhere. The publish releases the grant its own write() left behind first."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write("data/a.txt", b"a-v2")
        _a_bytes, a_ver = vol.read_with_version("data/a.txt")
        _b_bytes, b_ver = vol.read_with_version("data/b.txt")

        versions = vol.atomic_publish(
            [("data/a.txt", a_ver, b"a-v3"), ("data/b.txt", b_ver, b"b-v2")]
        )

        assert versions == {"data/a.txt": a_ver + 1, "data/b.txt": b_ver + 1}
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v3"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v2"
    finally:
        stop_coordinator(tmp_path)


# ----------------------------------------------------------------------
# Input validation — fail loud before any coordinator I/O
# ----------------------------------------------------------------------


def test_empty_write_set_raises(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        with pytest.raises(ValueError):
            vol.atomic_publish([])
    finally:
        stop_coordinator(tmp_path)


def test_duplicate_path_raises(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        with pytest.raises(ValueError):
            vol.atomic_publish([("data/a.txt", 1, b"x"), ("data/a.txt", 1, b"y")])
    finally:
        stop_coordinator(tmp_path)


def test_same_bytes_member_is_still_written_and_bumped(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A member whose new bytes equal its current bytes is NOT skipped — it is
    still written and its version bumped, so disk never diverges from the
    coordinator's recorded hash."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        versions = vol_a.atomic_publish(
            [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v1")]  # b unchanged
        )
        assert versions == {"data/a.txt": 2, "data/b.txt": 2}
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


def test_replace_failure_on_second_member_is_typed_and_names_landed(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A disk fault on the SECOND member's os.replace (after the coordinator has
    already committed the whole batch) raises a TYPED PublishMaterializationError
    naming exactly which members landed vs not — never a bare OSError implying
    nothing published — and the op guard is released."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        real_replace = vol_a._replace_tmp
        calls = {"n": 0}

        def boom(tmp, abs_path):
            calls["n"] += 1
            if calls["n"] == 2:  # a lands, b's rename faults
                raise OSError("injected disk-full on the second rename")
            return real_replace(tmp, abs_path)

        vol_a._replace_tmp = boom
        with pytest.raises(PublishMaterializationError) as exc:
            vol_a.atomic_publish(
                [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
            )
        # The typed error names the torn set: a landed, b did not.
        assert exc.value.landed == ("data/a.txt",)
        assert exc.value.not_landed == ("data/b.txt",)
        # On-disk state matches: a has the new bytes, b still holds its old bytes.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v2"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
        # Guard released despite the raise — a later op is not wedged.
        vol_a._replace_tmp = real_replace
        _bytes, version = vol_a.read_with_version("data/a.txt")
        assert isinstance(version, int)
    finally:
        stop_coordinator(tmp_path)


def test_staging_failure_leaves_disk_uniformly_old(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A disk fault while STAGING a later member (before any os.replace) leaves NO
    member replaced — disk is uniformly old (coordinator ahead of disk, not torn)
    — and raises PublishMaterializationError with landed empty."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        real_stage = vol_a._stage_tmp
        calls = {"n": 0}

        def boom(abs_path, data):
            calls["n"] += 1
            if calls["n"] == 2:  # a stages fine, b's staging faults
                raise OSError("injected disk-full while staging the second member")
            return real_stage(abs_path, data)

        vol_a._stage_tmp = boom
        with pytest.raises(PublishMaterializationError) as exc:
            vol_a.atomic_publish(
                [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
            )
        assert exc.value.landed == ()
        assert set(exc.value.not_landed) == {"data/a.txt", "data/b.txt"}
        # The message names the recovery the rest of this test performs.
        assert "with write()" in str(exc.value)
        # NEITHER file replaced — both hold their old bytes.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
        vol_a._stage_tmp = real_stage
        # The coordinator records b-v2 at the new version while disk holds b-v1,
        # so a versioned read cannot pair them — and reacquire() cannot clear it,
        # because disk never catches up on its own.
        with pytest.raises(StaleView):
            vol_a.read_with_version("data/b.txt")
        assert vol_a.reacquire("data/b.txt") == b"b-v1"
        with pytest.raises(StaleView):
            vol_a.read_with_version("data/b.txt")
        # The documented recovery: re-materialize the member with write().
        vol_a.write("data/b.txt", b"b-v2")
        data, version = vol_a.read_with_version("data/b.txt")
        assert data == b"b-v2"
        assert version == 3
    finally:
        stop_coordinator(tmp_path)


def test_multi_non_utf8_member_raises_before_io(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        with pytest.raises(ValueError):
            vol.atomic_publish(
                [("data/a.txt", 1, b"ok"), ("data/b.txt", 1, b"\xff\xfe")]
            )
        # Failed before any coordinator I/O → nothing on disk changed.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


def test_corruption_reason_is_non_retryable_not_staleview(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A corruption reason from commit_all maps to a NON-retryable CoherenceError,
    NOT a retryable StaleView (mirrors the size-1 CAS path). Corruption is
    unreachable via the pinned cut, so the wire body is injected directly to
    exercise the client's error-typing dispatch (defense-in-depth)."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol_a, _vol_b = _pair(tmp_path, fast_cfg)
    try:
        real_post = vol_a._post

        def synth(endpoint_path, payload):
            if endpoint_path == "/session/commit_all":
                return {"ok": False, "reason": "commit_all_corruption agent=x current_version=9"}
            return real_post(endpoint_path, payload)

        vol_a._post = synth
        with pytest.raises(CoherenceError) as exc:
            vol_a.atomic_publish(
                [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]
            )
        # Non-retryable: the plain CoherenceError, never the retryable StaleView.
        assert not isinstance(exc.value, StaleView)
        # Nothing written on disk.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


# FROZEN duplicates of what a multi-member publish raises when its commit is
# not confirmed: the coordinator's own unconfirmed answer, and an answer with
# nothing this client can classify — never built from the constants under test.
# Each ends with the publisher's own branch (#670).
_PUBLISH_OWN_BRANCH = (
    "If a re-read of a member returns bytes that are neither the publish's nor "
    "exactly the bytes this publish was based on for it, someone else "
    "committed: merge the publish's change into them and compare-and-swap at "
    "the version that read returned. If a re-read of a member is refused, or "
    "returns exactly the bytes this publish was based on for it, and this "
    "volume's guards_commit_landing is True, write the bytes this publish sent "
    "for it now with a plain write() from this volume: the publish's own commit "
    "does not hold it back. If that write() raises CommitLanding, another "
    "session's commit is landing: follow its message instead. If "
    "guards_commit_landing is not True, wait about a second between reads, for "
    "up to about a minute, before you write."
)
_PUBLISH_UNCONFIRMED = (
    "atomic_publish commit was not confirmed (the coordinator answered that "
    "its commit is unconfirmed); whether the batch landed at the coordinator "
    "is unknown, and no file was written. Re-read every member, and retry only "
    "if the publish is absent. " + _PUBLISH_OWN_BRANCH
)
_PUBLISH_UNCLASSIFIABLE = (
    "atomic_publish commit was answered with no outcome this client can "
    "classify (not a win, and no reason); whether the batch landed at the "
    "coordinator is unknown, and no file was written. Re-read every member, "
    "and retry only if the publish is absent. " + _PUBLISH_OWN_BRANCH
)


def _answer_commit_all_with(
    monkeypatch: pytest.MonkeyPatch, body: dict, sent: list[str]
) -> None:
    """Answer ``/session/commit_all`` with ``body`` — what a proxy or a gateway
    in front of the coordinator could send — and every other route for real."""
    real_post = coherent_volume_module._coordinator_post

    def answer(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path == "/session/commit_all":
            sent.append(path)
            return dict(body)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", answer)


@pytest.mark.parametrize(
    "body",
    [
        {"ok": False, "reason": ["commit_all_corruption"]},
        {"ok": False, "reason": {"reason": "conflict"}},
        {"ok": False, "reason": 7},
        {"ok": False, "reason": 1.5},
        {"ok": False, "reason": True},
        {"ok": False, "reason": 0},
        {"ok": False, "reason": None},
        {"ok": False},
    ],
    ids=["list", "object", "number", "float", "bool", "zero", "null", "absent"],
)
def test_a_commit_all_answer_whose_reason_is_not_a_string_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, body: dict
) -> None:
    """A non-win answer to the batch commit whose reason is not a string —
    the coordinator's own non-win answers always carry one — says nothing
    this client can classify: not the HELD conflict (which says nothing was
    committed), not a rejection it can name. Whether the batch landed at the
    coordinator is unknown, so it is ``CommitUnconfirmed`` (re-read; retry
    only if absent), as on the single-commit paths; nothing is written to
    disk, and the commit is sent once. Before, a number, float or bool
    reason escaped as a ``TypeError`` from the substring test, and a falsy
    or container one read as the HELD conflict."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        sent: list[str] = []
        _answer_commit_all_with(monkeypatch, body, sent)

        with pytest.raises(CommitUnconfirmed) as raised:
            vol.atomic_publish([("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")])

        assert sent == ["/session/commit_all"], "sent once, never retried"
        assert str(raised.value) == _PUBLISH_UNCLASSIFIABLE
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("on_error", ["strict", "degrade"])
@pytest.mark.parametrize(
    "body",
    [
        {"ok": False, "degraded": True, "reason": COMMIT_UNCONFIRMED_REASON},
        {"ok": False, "reason": COMMIT_UNCONFIRMED_REASON},
        {"ok": True, "degraded": True, "versions": {"data/a.txt": 2, "data/b.txt": 2}},
    ],
    ids=["degraded-envelope", "unconfirmed-reason", "degraded-win"],
)
def test_an_unconfirmed_commit_all_answer_is_commit_unconfirmed_in_both_modes(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    body: dict, on_error: str,
) -> None:
    """The coordinator's own unconfirmed answer to the batch commit — its
    watchdog envelope, or the bare ``commit_unconfirmed`` reason — is
    ``CommitUnconfirmed`` in BOTH ``on_error`` modes, as on the single-commit
    paths: an unconfirmed commit is never softened by degrade mode. Before,
    strict raised a plain ``CoherenceError`` and degrade reported the HELD
    conflict — "nothing was published" — for a batch that may have landed.
    A degraded answer that claims a win is not a confirmation either: its
    bytes, unconfirmed, never touch disk (before, degrade mode wrote them)."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(
        tmp_path, managed=("data/**",), on_error=on_error, config=fast_cfg  # type: ignore[arg-type]
    )
    try:
        sent: list[str] = []
        _answer_commit_all_with(monkeypatch, body, sent)

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            with pytest.raises(CommitUnconfirmed) as raised:
                vol.atomic_publish([("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")])

        assert str(raised.value) == _PUBLISH_UNCONFIRMED
        assert sent == ["/session/commit_all"], "sent once, never retried"
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("on_error", ["strict", "degrade"])
@pytest.mark.parametrize("version", [0, 1], ids=["new files", "files that were read"])
def test_a_session_not_opened_in_time_says_so_in_both_modes(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, version: int, on_error: str
) -> None:
    """The coordinator's watchdog answer to the opening names no session and no
    version, so no member may be reported as moved or as not new."""
    paths = ("data/a.txt", "data/b.txt")
    for path in paths if version else ():
        _seed(tmp_path, path, b"v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), on_error=on_error, config=fast_cfg)  # type: ignore[arg-type]
    try:
        sent: list[str] = []

        def post(_endpoint: CoordinatorEndpoint, route: str, _payload: dict, **_kwargs: object) -> object:
            sent.append(route)
            return {"ok": True, "degraded": True}

        monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            with pytest.raises(CoherenceError, match="session") as untold:
                vol.atomic_publish([(path, version, b"v2") for path in paths])
        assert type(untold.value) is (CoherenceError if on_error == "strict" else CommitUnconfirmed)
        assert sent == ["/session/begin"], "no commit was sent"
        assert [(tmp_path / path).exists() for path in paths] == [bool(version)] * 2
    finally:
        stop_coordinator(tmp_path)


# ----------------------------------------------------------------------
# A batch commit with no answer: never sent, or delivered (AE2, AE9)
# ----------------------------------------------------------------------
#
# What these do not prove: one machine and loopback only; no network partition;
# the hook client still fails open; a fresh attach to a dead recorded port still
# respawns (attach-leg respawn is unchanged); the Node coordinator is untouched.


def _fail_route(monkeypatch: pytest.MonkeyPatch, route: str, how: str, sent: list[str]) -> None:
    """Fail every request to ``route`` the way the real client fails it:
    ``refused`` sends it to a port that refuses (never sent); ``lost``
    delivers it to the coordinator, then loses the answer to a read timeout.
    Every other request goes to the coordinator. Records each route sent."""
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: CoordinatorEndpoint, path: str, payload: dict, **kwargs: object) -> object:
        sent.append(path)
        if path != route:
            return real_post(endpoint, path, payload, **kwargs)
        if how == "refused":
            return real_post(refused_endpoint(endpoint), path, payload, **kwargs)
        real_post(endpoint, path, payload, **kwargs)
        try:
            raise TimeoutError("timed out")
        except TimeoutError as exc:
            raise CoordinatorUnavailable(f"network error talking to coordinator: {exc}") from exc

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)


_WRITES = [("data/a.txt", 1, b"a-v2"), ("data/b.txt", 1, b"b-v2")]


@pytest.mark.parametrize(
    ("route", "how", "raises"),
    [
        ("/session/commit_all", "refused", CoordinatorUnreachable),
        ("/session/commit_all", "lost", CommitUnconfirmed),
        ("/session/begin", "refused", CoordinatorUnreachable),
    ],
    ids=["commit-never-sent", "commit-delivered", "begin-never-sent"],
)
def test_a_publish_whose_request_gets_no_answer_raises_by_delivery_and_writes_nothing(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    route: str, how: str, raises: type[CoherenceError],
) -> None:
    """AE2 for a multi-member publish. Its batch commit never sent (connect
    refused) cannot have landed: ``CoordinatorUnreachable``. Delivered, its
    answer lost, it may have: ``CommitUnconfirmed``, saying the outcome is
    unknown and to re-read. A session that never opened committed nothing:
    ``CoordinatorUnreachable``, and no commit is sent. No member is written
    in any case."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        sent: list[str] = []
        _fail_route(monkeypatch, route, how, sent)

        with pytest.raises(CoherenceError) as raised:
            vol.atomic_publish(_WRITES)

        assert type(raised.value) is raises, repr(raised.value)
        assert isinstance(raised.value.__cause__, CoordinatorUnavailable), repr(raised.value.__cause__)
        if how == "lost":
            assert "is unknown" in str(raised.value) and "Re-read" in str(raised.value)
        assert sent.count("/session/commit_all") == (0 if route == "/session/begin" else 1)
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


def test_a_degrade_publish_whose_commit_answer_is_lost_is_unconfirmed_as_before(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AE9: under ``on_error="degrade"`` a batch commit whose answer is lost
    warns once and raises ``CommitUnconfirmed``, as before, with the same
    unknown-outcome text a strict delivered commit gets; no member is
    written."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), on_error="degrade", config=fast_cfg)
    try:
        sent: list[str] = []
        _fail_route(monkeypatch, "/session/commit_all", "lost", sent)

        with warnings.catch_warnings(record=True) as warned:
            warnings.simplefilter("always")
            with pytest.raises(CommitUnconfirmed) as raised:
                vol.atomic_publish(_WRITES)

        assert "is unknown" in str(raised.value) and "Re-read" in str(raised.value)
        degraded = [w for w in warned if issubclass(w.category, CoherenceDegradedWarning)]
        assert vol.degradation_count == 1 and len(degraded) == 1, [str(w.message) for w in degraded]
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-v1"
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v1"
    finally:
        stop_coordinator(tmp_path)


# ----------------------------------------------------------------------
# A publish commit answered with an HTTP 5xx after it reached the coordinator
# ----------------------------------------------------------------------
#
# A 5xx says nothing of whether the work behind it ran: the coordinator's
# dispatcher answers 500 when a handler raises after its work, and a gateway in
# front of a remote coordinator answers 502, 503 or 504 after it forwarded the
# request. Each commit here reaches a coordinator running in this process,
# which records it, and only then is the status answered. What these do not
# prove: one machine and loopback only; the status is raised at the client's
# HTTP boundary, not sent by a real gateway.

#: The route each publish size commits on: one member takes write_cas_at's
#: compare-and-swap, more take the batch commit.
_COMMIT_ROUTE = {1: "/hooks/post-edit-cas", 2: "/session/commit_all"}
_MEMBERS = ("data/a.txt", "data/b.txt")


def _commit_of(size: int) -> Callable[[str, dict], bool]:
    """Picks the commit a publish of ``size`` members sends."""
    route = _COMMIT_ROUTE[size]
    return lambda path, _payload: path == route


def _read_members(vol: CoherentVolume, size: int) -> dict[str, int]:
    """The version each of the first ``size`` members is read at, the
    comparand its publish passes."""
    return {rel: vol.read_with_version(rel)[1] for rel in _MEMBERS[:size]}


@pytest.mark.parametrize("status", [500, 502, 503])
@pytest.mark.parametrize("size", [1, 2])
def test_a_strict_publish_answered_with_a_5xx_after_it_landed_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    size: int, status: int,
) -> None:
    """A strict publish of one member or of two reaches the coordinator, which
    records every member, and the answer to its commit is an HTTP 5xx.
    Whether the publish landed is unknown, so it raises ``CommitUnconfirmed``,
    as a degrade publish and the substrate session already do for the same
    answer. The text names the status and says the outcome is unknown and to
    re-read; it says nothing the answer carried, and does not call a status
    "no usable answer". The commit is sent once and no member is written.
    Before, strict raised a plain ``CoherenceError`` (MCP ``internal_error``,
    recover ``none``) for a publish the coordinator had recorded. A 503 is no
    special case: a gateway sends one after forwarding too."""
    targets = [_seed(tmp_path, rel, b"old") for rel in _MEMBERS[:size]]
    server = serve_in_process(tmp_path, f"publish-5xx-{size}-{status}")
    try:
        vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        versions = _read_members(vol, size)
        calls: list[tuple[str, dict, dict]] = []
        answer_with_status(monkeypatch, _commit_of(size), status, calls=calls)

        with pytest.raises(CoherenceError) as raised:
            vol.atomic_publish([(rel, version, b"new") for rel, version in versions.items()])

        recorded = {rel: recorded_version(server, rel) for rel in versions}
        assert recorded == {rel: v + 1 for rel, v in versions.items()}, "control: every member was recorded"
        assert [t.read_bytes() for t in targets] == [b"old"] * size, "a file was written"
        assert [path for path, _p, _k in calls].count(_COMMIT_ROUTE[size]) == 1, "sent once, never retried"
        message = str(raised.value)
        assert type(raised.value) is CommitUnconfirmed, repr(raised.value)
        assert f"HTTP {status}" in message, message
        assert "is unknown" in message and "Re-read" in message, message
        assert "no usable answer" not in message, message
        rendered = "".join(traceback.format_exception(raised.value))
        assert ANSWERED_TEXT not in rendered, "the answer's text reached the error"
    finally:
        server.shutdown()


#: FROZEN duplicate of what a strict multi-member publish raises for a 5xx.
_PUBLISH_UNCONFIRMED_5XX = (
    "atomic_publish commit could not be confirmed: the coordinator answered "
    "with HTTP {status}, so whether the batch landed at the coordinator is "
    "unknown, and no file was written. Re-read every member, and retry only "
    "if the publish is absent. " + _PUBLISH_OWN_BRANCH
)


@pytest.mark.parametrize("status", [500, 502])
def test_a_strict_publish_its_coordinator_answers_with_a_5xx_after_recording_it_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, status: int,
) -> None:
    """End to end, nothing faked at the client: a two-member publish's batch
    commit reaches the coordinator, whose real handler records both members,
    and the coordinator's socket then answers HTTP ``status`` in place of the
    win. A 500 is its dispatcher's answer to a handler that raised after its
    work; a 502 is what a gateway in front of it sends after forwarding, with
    its own text in the reason phrase and body. Strict raises
    ``CommitUnconfirmed`` naming the status alone, with no ``HTTPError`` on its
    chain; the batch commit ran once and no member was written."""
    import json
    import urllib.error

    import ccs.adapters.claude_code.coordinator_server as coordinator_server_module

    targets = [_seed(tmp_path, rel, b"old") for rel in _MEMBERS]
    server = serve_in_process(tmp_path, f"publish-wire-5xx-{status}")
    route = ("POST", "/session/commit_all")
    real_commit_all = coordinator_server_module._ROUTES[route]
    held_back: list[tuple[int, dict]] = []

    def answer_the_status_after_the_work(req: object, coordinator: object) -> None:
        # The handler answers through req._json. An instance attribute holds
        # that answer back, so the work runs and records the batch, and the
        # status goes out in its place.
        req._json = lambda answered, body: held_back.append((answered, body))  # type: ignore[attr-defined]
        try:
            real_commit_all(req, coordinator)
        finally:
            del req._json  # type: ignore[attr-defined]
        if status == 500:
            raise RuntimeError(ANSWERED_TEXT)
        body = json.dumps({"error": ANSWERED_TEXT}).encode()
        req.send_response(status, ANSWERED_TEXT)  # type: ignore[attr-defined]
        req.send_header("Content-Type", "application/json")  # type: ignore[attr-defined]
        req.send_header("Content-Length", str(len(body)))  # type: ignore[attr-defined]
        req.end_headers()  # type: ignore[attr-defined]
        req.wfile.write(body)  # type: ignore[attr-defined]

    monkeypatch.setitem(coordinator_server_module._ROUTES, route, answer_the_status_after_the_work)
    try:
        vol = CoherentVolume(tmp_path, managed=("data/**",), on_error="strict", config=fast_cfg)
        versions = _read_members(vol, len(_MEMBERS))

        with pytest.raises(CoherenceError) as raised:
            vol.atomic_publish([(rel, version, b"new") for rel, version in versions.items()])

        assert [(answered, body.get("ok")) for answered, body in held_back] == [(200, True)], (
            "control: the batch commit ran once and won"
        )
        recorded = {rel: recorded_version(server, rel) for rel in versions}
        assert recorded == {rel: v + 1 for rel, v in versions.items()}, "control: every member was recorded"
        assert type(raised.value) is CommitUnconfirmed, repr(raised.value)
        assert str(raised.value) == _PUBLISH_UNCONFIRMED_5XX.format(status=status)
        assert [t.read_bytes() for t in targets] == [b"old"] * len(_MEMBERS), "a member was written"
        chain, link = [], raised.value
        while link is not None:
            chain.append(link)
            link = link.__cause__ or link.__context__
        assert not [cause for cause in chain if isinstance(cause, urllib.error.HTTPError)], chain
        rendered = "".join(traceback.format_exception(raised.value))
        assert ANSWERED_TEXT not in rendered, "the answer's text reached the error"
    finally:
        server.shutdown()


@pytest.mark.parametrize("size", [1, 2])
def test_a_strict_publish_refused_with_a_4xx_keeps_its_plain_error(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, size: int,
) -> None:
    """Control: a 4xx is a definite refusal, never an unknown outcome. A strict
    publish whose commit is refused with one, before the coordinator ran it,
    raises the plain ``CoherenceError`` naming the request and its status, as
    it always has; no member is recorded or written."""
    targets = [_seed(tmp_path, rel, b"old") for rel in _MEMBERS[:size]]
    server = serve_in_process(tmp_path, f"publish-4xx-{size}")
    try:
        vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        versions = _read_members(vol, size)
        answer_with_status(monkeypatch, _commit_of(size), 400, forwarded=False)

        with pytest.raises(CoherenceError) as raised:
            vol.atomic_publish([(rel, version, b"new") for rel, version in versions.items()])

        assert type(raised.value) is CoherenceError, repr(raised.value)
        assert str(raised.value) == f"coordinator request to {_COMMIT_ROUTE[size]} failed: HTTP 400"
        assert {rel: recorded_version(server, rel) for rel in versions} == versions, "a member was recorded"
        assert [t.read_bytes() for t in targets] == [b"old"] * size, "a file was written"
    finally:
        server.shutdown()


@pytest.mark.parametrize("status", [500, 502, 503])
@pytest.mark.parametrize("size", [1, 2])
def test_a_degrade_publish_answered_with_a_5xx_after_it_landed_behaves_as_before(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    size: int, status: int,
) -> None:
    """Control: under ``on_error="degrade"`` a publish whose commit is
    answered with a 5xx after it landed changes nothing. It warns once,
    naming the request and its status and nothing the answer carried, counts,
    and raises ``CommitUnconfirmed``; no member is written."""
    targets = [_seed(tmp_path, rel, b"old") for rel in _MEMBERS[:size]]
    server = serve_in_process(tmp_path, f"publish-degrade-5xx-{size}-{status}")
    try:
        vol = CoherentVolume(tmp_path, managed=("data/**",), on_error="degrade", config=fast_cfg)
        versions = _read_members(vol, size)
        answer_with_status(monkeypatch, _commit_of(size), status)

        with warnings.catch_warnings(record=True) as warned:
            warnings.simplefilter("always")
            with pytest.raises(CommitUnconfirmed):
                vol.atomic_publish([(rel, version, b"new") for rel, version in versions.items()])

        recorded = {rel: recorded_version(server, rel) for rel in versions}
        assert recorded == {rel: v + 1 for rel, v in versions.items()}, "control: every member was recorded"
        degraded = [str(w.message) for w in warned if issubclass(w.category, CoherenceDegradedWarning)]
        route = _COMMIT_ROUTE[size]
        assert degraded == [f"CoherentVolume degraded: coordinator request to {route} failed: HTTP {status}"]
        assert vol.degradation_count == 1
        assert [t.read_bytes() for t in targets] == [b"old"] * size, "a file was written"
    finally:
        server.shutdown()


# ----------------------------------------------------------------------
# Foreign-edit boundary (SB-18 × SB-23) — pinned, deliberately asymmetric
# ----------------------------------------------------------------------
#
# atomic_publish is VERSION-OCC against the coordinator, and only volume-mediated
# writes advance versions. The multi-member session path never re-reads disk
# between the caller's read and materialization, so an out-of-band edit in that
# window cannot version-mismatch and is NOT content-checked — the SB-23 predicate
# (_check_foreign_edit) does not run there, even though the caller's read seeds
# its baseline. This is the DOCUMENTED boundary (the API is for volume-mediated
# writer sets only — see the docstring's foreign-edit paragraph and the guide's
# scope note), not an accident. These tests pin both publish surfaces so any
# change to the boundary is a deliberate, test-flipping decision; write()'s and
# write_cas's fail-closed contrast is pinned in test_coherent_volume.py
# (test_write_denies_foreign_edit_by_default,
# test_write_cas_on_foreign_edit_wedges_not_stale_view).


def test_multi_publish_overwrites_foreign_edit_documented_boundary(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """An out-of-band disk edit between read_with_version and a MULTI-member
    publish advances no version, so the batch commits and overwrites it — the
    seeded SB-23 baseline is not consulted on this path. Flipping this behavior
    means flipping this test WITH the docstring/guide/README scope notes."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    _seed(tmp_path, "data/b.txt", b"b-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        _, version_a = vol.read_with_version("data/a.txt")
        _, version_b = vol.read_with_version("data/b.txt")  # seeds the baseline
        # Straight to disk: no volume, no version advance — a hand edit.
        (tmp_path / "data/b.txt").write_bytes(b"b-FOREIGN")

        versions = vol.atomic_publish(
            [("data/a.txt", version_a, b"a-v2"), ("data/b.txt", version_b, b"b-v2")]
        )

        assert versions == {
            "data/a.txt": version_a + 1,
            "data/b.txt": version_b + 1,
        }
        # The foreign bytes are gone — the documented cost of the version-OCC
        # boundary on the session path.
        assert (tmp_path / "data/b.txt").read_bytes() == b"b-v2"
    finally:
        stop_coordinator(tmp_path)


def test_single_publish_fails_closed_on_foreign_edit(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The SAME edit against a SINGLE-member publish fails closed: the standalone
    CAS path's comparand read is hash-checked under a re-minted identity, so the
    foreign bytes deny the read and the publish wedges instead of clobbering.
    Pins the intra-API asymmetry the boundary comment above documents."""
    _seed(tmp_path, "data/a.txt", b"a-v1")
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        _, version_a = vol.read_with_version("data/a.txt")
        (tmp_path / "data/a.txt").write_bytes(b"a-FOREIGN")

        with pytest.raises(ViewWedged):
            vol.atomic_publish([("data/a.txt", version_a, b"a-v2")])

        # Fail-closed: the foreign edit survives, nothing was published.
        assert (tmp_path / "data/a.txt").read_bytes() == b"a-FOREIGN"
    finally:
        stop_coordinator(tmp_path)
