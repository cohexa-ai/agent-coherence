"""The commit-landing vocabulary (#670): the reason, the bound, the refusal and
the file probe a coordinator compares to tell when a commit's bytes landed.

``commit_landing`` is a WIRE value: clients and the MCP mapper branch on
``reason == CONSTANT``, never on the message. It is pinned to a literal and must
not collide with any reason a client could receive in the same body.
"""

from __future__ import annotations

import multiprocessing
import os
import pickle
import re
import time
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pytest

from ccs.core import exceptions as exceptions_module
from ccs.core.commit_landing import COMMIT_LANDING_TTL_SEC, FileProbe, probe_file
from ccs.core.exceptions import COMMIT_LANDING_REASON, CoherenceError, CommitLanding, StaleView


def test_commit_landing_reason_is_its_own_wire_value() -> None:
    assert COMMIT_LANDING_REASON == "commit_landing"


def test_commit_landing_reason_collides_with_no_existing_reason() -> None:
    """A shared value would route this refusal into another one's recovery."""
    existing: set[str] = set()
    for name, value in vars(exceptions_module).items():
        if name == "COMMIT_LANDING_REASON" or not name.isupper():
            continue
        if isinstance(value, str) and name.endswith("REASON"):
            existing.add(value)
        elif isinstance(value, frozenset | set) and name.endswith("REASONS"):
            existing |= {item for item in value if isinstance(item, str)}
    assert len(existing) > 20  # the scan found the reason block, not an empty one
    assert COMMIT_LANDING_REASON not in existing


def test_commit_landing_is_a_stale_view_carrying_its_reason_and_fields() -> None:
    err = CommitLanding("notes/plan.md", 2, 7)
    assert isinstance(err, StaleView)
    assert isinstance(err, CoherenceError)
    assert CommitLanding.reason == "commit_landing"
    assert err.reason == COMMIT_LANDING_REASON
    assert err.path == "notes/plan.md"
    assert err.committed_version == 2
    assert err.expires_in_sec == 7


def test_commit_landing_constructor_never_parses_its_fields() -> None:
    err = CommitLanding(None, None, None)
    assert err.path is None
    assert err.committed_version is None
    assert err.expires_in_sec is None


@pytest.mark.parametrize("args", [("notes/plan.md", 2, 7), (None, None, None), ("a", 5, 0.5)])
def test_commit_landing_pickle_round_trip_keeps_type_and_fields(args: tuple[object, ...]) -> None:
    err = CommitLanding(*args)
    restored = pickle.loads(pickle.dumps(err))
    assert type(restored) is CommitLanding
    assert (restored.path, restored.committed_version, restored.expires_in_sec) == args
    assert str(restored) == str(err)


@pytest.fixture(scope="module")
def spawned_worker() -> Iterator[ProcessPoolExecutor]:
    with ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context("spawn")) as worker:
        yield worker


def _raise(error: BaseException) -> None:
    raise error


def test_commit_landing_crosses_a_spawned_process(spawned_worker: ProcessPoolExecutor) -> None:
    restored = spawned_worker.submit(_raise, CommitLanding("notes/plan.md", 2, 7)).exception(timeout=120)
    assert type(restored) is CommitLanding
    assert restored.reason == COMMIT_LANDING_REASON
    assert (restored.path, restored.committed_version, restored.expires_in_sec) == ("notes/plan.md", 2, 7)


def test_message_starts_with_the_reason_and_says_nothing_was_written() -> None:
    message = str(CommitLanding("p", 7, 3))
    assert message.startswith("commit_landing")
    assert "nothing was written" in message.lower()


def test_message_tells_the_caller_what_to_do() -> None:
    message = str(CommitLanding("p", 7, 3))
    assert "has not reached disk yet" in message
    for name in ("write()", "write_cas", "write_cas_at", "atomic_publish", "commit_if_basis"):
        assert name in message
    assert "wait about a second" in message.lower()
    assert "read_with_version()" in message
    assert "follow the message of that refusal" in message, "past the bound, whether to write depends on who holds the file"


def test_message_states_the_bound_from_the_constant() -> None:
    assert f"{COMMIT_LANDING_TTL_SEC:g} seconds" in str(CommitLanding("p", 7, 3))


def test_message_carries_no_version_digits_and_no_issue_reference() -> None:
    """The message is relayed verbatim to a model: a version number there reads
    as a comparand, and an issue number means nothing to it."""
    version = 4242
    message = str(CommitLanding("p", version, 3))
    assert str(version) not in message
    assert "#" not in message
    assert re.findall(r"\d+", message) == [f"{COMMIT_LANDING_TTL_SEC:g}"]


def test_commit_landing_defines_no_bool_class_attribute() -> None:
    """A bool flag on the class would let a handler branch on it instead of the
    reason."""
    own = {name: value for name, value in vars(CommitLanding).items() if not name.startswith("__")}
    assert not [name for name, value in own.items() if isinstance(value, bool)]


def test_the_bound_is_sixty_seconds() -> None:
    assert COMMIT_LANDING_TTL_SEC == 60.0


def test_probe_of_an_absent_path_is_absent(tmp_path: Path) -> None:
    probe = probe_file(tmp_path / "missing.txt")
    assert probe.is_absent
    assert probe.identity is None


def test_probe_of_a_file_carries_its_lstat_identity(tmp_path: Path) -> None:
    target = tmp_path / "f.txt"
    target.write_text("hello")
    st = os.lstat(target)
    probe = probe_file(target)
    assert not probe.is_absent
    assert probe.identity == (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def test_probes_of_an_untouched_file_are_equal_whenever_taken(tmp_path: Path) -> None:
    target = tmp_path / "f.txt"
    target.write_text("hello")
    first = probe_file(target)
    time.sleep(0.01)
    second = probe_file(target)
    assert first.taken_at < second.taken_at
    assert first == second


def test_a_rename_over_the_file_changes_the_probe(tmp_path: Path) -> None:
    target = tmp_path / "f.txt"
    target.write_text("hello")
    before = probe_file(target)
    replacement = tmp_path / "f.tmp"
    replacement.write_text("hello")  # identical bytes: only the inode differs
    os.replace(replacement, target)
    assert probe_file(target) != before


def test_absent_differs_from_present(tmp_path: Path) -> None:
    target = tmp_path / "f.txt"
    absent = probe_file(target)
    target.write_text("x")
    assert probe_file(target) != absent
    assert probe_file(tmp_path / "other.txt") == absent


@pytest.mark.parametrize("present", [True, False], ids=["present", "absent"])
def test_probe_is_stamped_no_later_than_its_read_of_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, present: bool
) -> None:
    """A stamp taken after the read returns can be later than a mark set while
    the read ran, though the probe shows the file from before that mark. The
    probe would then count as taken after the mark and could admit a writer
    inside the newer commit's window."""
    target = tmp_path / "f.txt"
    if present:
        target.write_text("hello")
    read_started: list[float] = []
    real_lstat = os.lstat

    def slow_lstat(path: object, *args: object, **kwargs: object) -> os.stat_result:
        if Path(path) == target:  # type: ignore[arg-type]
            read_started.append(time.monotonic())
            time.sleep(0.005)  # a stat that takes a while, as on a network filesystem
        return real_lstat(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "lstat", slow_lstat)
    probe = probe_file(target)

    assert len(read_started) == 1, "precondition: the probe reads the file once"
    assert probe.taken_at <= read_started[0]


def test_probe_is_stamped_with_monotonic_time_and_is_immutable(tmp_path: Path) -> None:
    low = time.monotonic()
    probe = probe_file(tmp_path / "missing.txt")
    high = time.monotonic()
    assert low <= probe.taken_at <= high
    with pytest.raises(AttributeError):
        probe.taken_at = 0.0  # type: ignore[misc]
    assert isinstance(probe, FileProbe)
