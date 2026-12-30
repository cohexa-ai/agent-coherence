# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The rules a volume keeps coordinator epochs by, without a coordinator."""

from __future__ import annotations

import copy
import pickle
from dataclasses import asdict, fields, replace

import pytest

from ccs.adapters._epoch_tokens import EpochTokens, answered_epoch, epoch_field, lowest_epoch
from ccs.core.basis import BasisMember


def test_a_path_nothing_is_known_of_has_no_number() -> None:
    tokens = EpochTokens()
    assert tokens.for_version("a", 1) is None
    assert tokens.for_write("a", None) is None


def test_a_read_answers_for_its_own_version_and_its_own_path_only() -> None:
    tokens = EpochTokens()
    tokens.note_read("a", 3, "5")
    assert [tokens.for_version("a", version) for version in (2, 3, 4)] == [None, "5", None]
    assert tokens.for_version("b", 3) is None


def test_a_later_read_replaces_the_number_a_newer_and_an_older_one_alike() -> None:
    tokens = EpochTokens()
    for version, epoch in ((3, "5"), (2, "6"), (3, "4")):
        tokens.note_read("a", version, epoch)
        assert tokens.for_version("a", version) == epoch


def test_a_write_takes_what_it_was_acquired_under_only_for_a_path_with_no_entry() -> None:
    tokens = EpochTokens()
    assert tokens.for_write("a", "6") == "6"
    assert tokens.for_write("a", "7") == "7", "an acquire is not kept"
    tokens.note_read("a", 3, "5")
    assert tokens.for_write("a", "6") == "5"


def test_a_read_answered_without_a_number_is_kept_as_such() -> None:
    """The bytes the caller holds have no number. The acquire's must not be
    sent for them."""
    tokens = EpochTokens()
    tokens.note_read("a", 3, "5")
    tokens.note_read("a", 3, None)
    assert tokens.for_version("a", 3) is None
    assert tokens.for_write("a", "6") is None


def test_a_win_moves_the_version_and_keeps_the_number_that_was_sent() -> None:
    tokens = EpochTokens()
    tokens.note_read("a", 3, "5")
    tokens.note_win("a", 4, "5")
    assert (tokens.for_version("a", 3), tokens.for_version("a", 4)) == (None, "5")
    tokens.note_win("a", 5, None)
    assert tokens.for_version("a", 5) is None
    assert tokens.for_write("a", "6") is None


def test_a_win_that_names_no_version_serves_a_later_write_alone() -> None:
    tokens = EpochTokens()
    tokens.note_win("a", None, "5")
    assert tokens.for_write("a", "6") == "5"
    assert [tokens.for_version("a", version) for version in (1, 2)] == [None, None]


def test_a_forgotten_path_is_as_one_never_read() -> None:
    tokens = EpochTokens()
    tokens.note_read("a", 3, "5")
    tokens.forget("a")
    tokens.forget("never read")
    assert tokens.for_version("a", 3) is None
    assert tokens.for_write("a", "6") == "6"


@pytest.mark.parametrize(
    ("epochs", "expected"),
    [
        (["9", "10"], "9"), (["10", "9", "11"], "9"), (["5", "5"], "5"), (["0", "1"], "0"),
        (["18446744073709551616", "2"], "2"),
        (["5", None], None), ([None, None], None), ([], None),
        (["5", "a-label"], None), (["a-label", "a-label"], None),
        (["05", "6"], None), (["5", " 6"], None), (["5", "6\n"], None), (["-1", "6"], None), (["5", "٦"], None),
        (["a-label"], "a-label"), (["05"], "05"), ([None], None),
    ],
    ids=repr,
)
def test_several_views_name_the_lowest_or_none(epochs: list[str | None], expected: str | None) -> None:
    """A commit over one view sends what that view was answered with, a label
    of a store that counts nothing included."""
    assert lowest_epoch(epochs) == expected
    assert lowest_epoch(iter(epochs)) == expected


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ({"coordinator_epoch": "5"}, "5"), ({"coordinator_epoch": "x" * 64}, "x" * 64),
        ({"coordinator_epoch": "x" * 65}, None), ({"coordinator_epoch": ""}, None),
        ({"coordinator_epoch": 5}, None), ({"coordinator_epoch": None}, None),
        ({"version": 1}, None), ({}, None), (None, None), (["coordinator_epoch"], None),
    ],
    ids=lambda value: repr(value)[:40],
)
def test_only_a_number_that_can_be_sent_back_counts_as_one(answer: object, expected: str | None) -> None:
    assert answered_epoch(answer) == expected


def test_a_commit_without_a_number_gains_no_key() -> None:
    assert (epoch_field(None), epoch_field("5")) == ({}, {"epoch_token": "5"})


# --- the number a basis member carries itself -------------------------------------

_MEMBER = BasisMember("a.txt", 3, "4f1b7c2e-0000-4000-8000-000000000001", read_epoch="5")
_HASH = "0" * 64


@pytest.mark.parametrize(
    "duplicate",
    [copy.copy, copy.deepcopy, lambda member: pickle.loads(pickle.dumps(member)),
     lambda member: replace(member, content_hash=_HASH)],
    ids=["copy", "deepcopy", "pickle", "named hash"],
)
def test_a_copy_of_a_member_keeps_the_number_of_its_read(duplicate) -> None:
    assert duplicate(_MEMBER).read_epoch == "5"


@pytest.mark.parametrize(
    "serialized", [BasisMember.to_wire, asdict], ids=["wire form", "fields"]
)
def test_a_member_rebuilt_from_its_serialized_form_has_no_number(serialized) -> None:
    rebuilt = BasisMember(**serialized(_MEMBER))
    assert rebuilt == _MEMBER
    assert rebuilt.read_epoch is None
    assert BasisMember.from_wire(serialized(_MEMBER)).read_epoch is None


def test_the_number_of_a_member_shows_nowhere() -> None:
    plain = replace(_MEMBER, read_epoch=None)
    assert (_MEMBER == plain, hash(_MEMBER) == hash(plain), repr(_MEMBER) == repr(plain)) == (True,) * 3
    assert _MEMBER.to_wire() == plain.to_wire()
    assert "read_epoch" not in {field.name for field in fields(BasisMember)}
    assert BasisMember("a.txt", 3).read_epoch is None
