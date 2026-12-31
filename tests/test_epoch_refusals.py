"""The words of a commit refused over the coordinator epoch it names: two
reasons and one error, the same on every surface that carries a refusal.

Every one is a WIRE value, so each is pinned to a hand-written literal. No
registry in this package answers with one of them.
"""

from __future__ import annotations

import pickle
from typing import get_args, get_type_hints
from uuid import UUID

import pytest

from ccs.core import exceptions as exc
from ccs.core.basis import BASIS_TARGET_REFUSAL_REASONS, TargetRefusal
from ccs.core.exceptions import (
    CasRetriesExhausted,
    CasRetryable,
    CasUnissuable,
    CasVersionConflict,
    CoherenceError,
    CommitEpochRefused,
    CommitNotAllowed,
    CommitPreempted,
    CommitUnconfirmed,
    EpochRefused,
    StaleReadGeneration,
)
from ccs.core.types import ConflictDetail, EpochClaim

_ARTIFACT = UUID("6f1c2b9e-3d4a-4f5b-8c7d-9e0a1b2c3d4e")
_REASONS = ("epoch_stale", "epoch_required")
_WIRE_WORDS = (*_REASONS, "cas_unissuable")


def test_the_three_words_are_these() -> None:
    assert (exc.EPOCH_STALE_REASON, exc.EPOCH_REQUIRED_REASON, exc.CAS_UNISSUABLE_REASON) == _WIRE_WORDS


def test_a_conflict_can_carry_these_five_reasons() -> None:
    reasons = get_args(get_type_hints(ConflictDetail)["reason"])
    assert reasons == ("version_mismatch", "other_holder", "stale_read_generation", *_REASONS)


@pytest.mark.parametrize("word", _WIRE_WORDS)
def test_no_word_reads_as_another_kind_of_answer(word: str) -> None:
    """A client reads the failure envelope by its prefix, and a batch's
    corruption by a word in the reason."""
    assert not word.startswith(exc.HANDLER_FAILURE_REASON_PREFIX)
    assert "corruption" not in word


@pytest.mark.parametrize("word", _WIRE_WORDS)
def test_a_basis_commit_names_each_as_its_targets_refusal(word: str) -> None:
    refusal = TargetRefusal("plan.md", word, 4)
    assert word in BASIS_TARGET_REFUSAL_REASONS
    assert TargetRefusal.from_wire(refusal.to_wire()) == refusal
    assert refusal.to_wire()["reason"] == word


@pytest.mark.parametrize("named", ["5", None])
def test_a_basis_commits_refusal_carries_the_two_numbers_under_one_key(named: str | None) -> None:
    """Under a key of its own, so a client cannot take the store's number for
    the number of what it read."""
    refusal = TargetRefusal("plan.md", "epoch_stale", 4, named_epoch=named, store_epoch="7")
    assert refusal.to_wire() == {
        "path": "plan.md", "reason": "epoch_stale", "current_version": 4, "epochs": {"named": named, "store": "7"},
    }
    assert TargetRefusal.from_wire(refusal.to_wire()) == refusal


@pytest.mark.parametrize("epochs", [None, "7", ["5", "7"], {}, {"named": 5, "store": 7}], ids=repr)
def test_numbers_that_are_no_text_are_left_out_of_a_basis_commits_refusal(epochs: object) -> None:
    """They explain the refusal and decide nothing."""
    body = {"path": "plan.md", "reason": "epoch_stale", "current_version": 4, "epochs": epochs}
    assert TargetRefusal.from_wire(body) == TargetRefusal("plan.md", "epoch_stale", 4)


@pytest.mark.parametrize(
    ("reason", "says"),
    [("epoch_stale", "has advanced since"), ("epoch_required", "names no coordinator epoch")],
)
def test_each_reason_has_its_own_advice(reason: str, says: str) -> None:
    conflict = CasVersionConflict("plan.md", 4, 4, reason=reason)
    exhausted = CasRetriesExhausted("plan.md", 3, 4, last_conflict_reason=reason)
    for message in (str(conflict), str(exhausted), str(EpochRefused(reason))):
        assert reason in message and says in message and "no write landed" in message


@pytest.mark.parametrize("reason", _REASONS)
def test_a_refused_commit_under_a_grant_names_its_reason(reason: str) -> None:
    refused = EpochRefused(reason)
    assert isinstance(refused, CoherenceError) and refused.reason == reason
    # Neither says that the grant or the claim was lost, or that a commit may have landed.
    assert not isinstance(refused, (StaleReadGeneration, CommitNotAllowed, CommitUnconfirmed, CasRetryable))
    rebuilt = pickle.loads(pickle.dumps(refused))  # noqa: S301 - our own bytes
    assert (type(rebuilt), rebuilt.reason, str(rebuilt)) == (EpochRefused, reason, str(refused))


@pytest.mark.parametrize("named", ["5", None])
def test_a_refusal_carries_the_two_numbers_and_never_says_them(named: str | None) -> None:
    refused = EpochRefused("epoch_stale", named_epoch=named, store_epoch="7654321")
    conflict = ConflictDetail("epoch_stale", 4, named_epoch=named, store_epoch="7654321")
    for one in (refused, conflict):
        rebuilt = pickle.loads(pickle.dumps(one))  # noqa: S301 - our own bytes
        assert (rebuilt.named_epoch, rebuilt.store_epoch) == (one.named_epoch, one.store_epoch) == (named, "7654321")
        assert "7654321" not in str(one) and "7654321" not in repr(one)
        assert exc._epoch_fields(one) == {"epochs": {"named": named, "store": "7654321"}}  # noqa: SLF001
    assert conflict != ConflictDetail("epoch_stale", 4)


def test_any_other_refusal_says_nothing_about_an_epoch() -> None:
    for one in (ConflictDetail("version_mismatch", 4), TargetRefusal("plan.md", "other_holder", 4)):
        assert exc._epoch_fields(one) == {}  # noqa: SLF001 - the one place that builds the key


def test_a_commit_that_names_none_is_told_what_helps_when_reading_again_does_not() -> None:
    assert "upgrade this client" in str(EpochRefused("epoch_required"))
    assert "https address" in str(EpochRefused("epoch_required"))


def test_an_epoch_refusal_takes_no_other_reason() -> None:
    with pytest.raises(ValueError, match="'version_mismatch'"):
        EpochRefused("version_mismatch")


@pytest.mark.parametrize(("reason", "says"), [
    ("epoch_stale", "has advanced since"), ("epoch_required", "upgrade this client"),
    ("cas_unissuable", "no record of giving out"),
])
def test_a_write_refused_after_its_bytes_landed_says_so_and_is_still_a_preempt(reason: str, says: str) -> None:
    """Every handler of a write whose commit was lost has to see this one: the
    file is ahead of the coordinator either way. The advice of the other
    refusals, which says that nothing landed, would be false."""
    refused = CommitEpochRefused(reason, named_epoch="5", store_epoch="7654321")
    assert isinstance(refused, CommitPreempted)
    assert str(refused).startswith(reason) and says in str(refused) and "the bytes are on disk" in str(refused)
    assert "landed" not in str(refused) and "7654321" not in str(refused)
    rebuilt = pickle.loads(pickle.dumps(refused))  # noqa: S301 - our own bytes
    assert (type(rebuilt), str(rebuilt), vars(rebuilt)) == (CommitEpochRefused, str(refused), vars(refused))


@pytest.mark.parametrize("reason", ["commit_preempted", "version_mismatch", ""])
def test_a_write_refused_for_another_reason_is_not_this_kind(reason: str) -> None:
    with pytest.raises(ValueError, match=repr(reason)):
        CommitEpochRefused(reason)


def test_an_unissuable_value_is_named_and_never_repeated() -> None:
    error = CasUnissuable(_ARTIFACT, "epoch_token")
    assert error.reason == "cas_unissuable"
    assert str(_ARTIFACT) in str(error) and "epoch_token" in str(error) and "nothing landed" in str(error)
    assert not isinstance(error, (CasRetryable, CommitUnconfirmed))
    rebuilt = pickle.loads(pickle.dumps(error))  # noqa: S301 - our own bytes
    assert (type(rebuilt), rebuilt.artifact_id, rebuilt.comparand, str(rebuilt)) == (
        CasUnissuable, _ARTIFACT, "epoch_token", str(error),
    )


def test_a_claim_says_what_was_sent_and_whether_one_is_required() -> None:
    assert EpochClaim() == EpochClaim(token=None, required=False)
    assert EpochClaim("5", True) == EpochClaim(token="5", required=True)
