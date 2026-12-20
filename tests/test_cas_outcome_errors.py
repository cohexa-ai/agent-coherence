# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The two backend outcome errors a registry call can raise when the store
answers neither "won" nor "refused": nothing landed (retry), or the outcome is
unknown (re-read before anything else). Also the refusal a registry that keeps
no version history raises when asked to keep or read one, and the reasons the
coordinator's refusals to bind a backend carry."""

from __future__ import annotations

import pickle
from uuid import UUID

import pytest

from ccs.core import exceptions
from ccs.core.exceptions import (
    CAS_RETRYABLE_REASON,
    COMMIT_UNCONFIRMED_REASON,
    RETENTION_NOT_DECLARED_REASON,
    CasIndeterminate,
    CasRetryable,
    CoherenceError,
    CommitUnconfirmed,
    RetentionNotDeclared,
)

_ARTIFACT = UUID(int=7)


def test_retryable_is_a_coherence_error_with_its_own_reason() -> None:
    err = CasRetryable(_ARTIFACT, "40P01")
    assert isinstance(err, CoherenceError)
    assert not isinstance(err, RuntimeError)
    assert not isinstance(err, CommitUnconfirmed)
    assert err.reason == CAS_RETRYABLE_REASON


def test_indeterminate_is_an_unconfirmed_commit() -> None:
    err = CasIndeterminate(_ARTIFACT, "connection_lost")
    assert isinstance(err, CommitUnconfirmed)
    assert isinstance(err, CoherenceError)
    assert not isinstance(err, RuntimeError)
    assert err.reason == COMMIT_UNCONFIRMED_REASON


def test_retryable_reason_is_new() -> None:
    taken = {
        value
        for name, value in vars(exceptions).items()
        if name.endswith("_REASON") and name != "CAS_RETRYABLE_REASON" and isinstance(value, str)
    }
    assert CAS_RETRYABLE_REASON not in taken


@pytest.mark.parametrize("cls", [CasRetryable, CasIndeterminate])
def test_round_trips_through_pickle(cls: type[CoherenceError]) -> None:
    # Both errors cross a process boundary in the live race tests; the bytes
    # unpickled here are the ones this test just produced.
    err = cls(_ARTIFACT, "57014")
    back = pickle.loads(pickle.dumps(err))
    assert type(back) is cls
    assert (back.artifact_id, back.cause, back.reason) == (_ARTIFACT, "57014", err.reason)
    assert str(back) == str(err)


@pytest.mark.parametrize("cls", [CasRetryable, CasIndeterminate])
def test_message_names_only_the_artifact_and_the_cause(cls: type[CoherenceError]) -> None:
    message = str(cls(_ARTIFACT, "08006"))
    assert str(_ARTIFACT) in message
    assert "08006" in message
    assert message.startswith(cls.reason)


def test_retention_not_declared_is_a_coherence_error_with_its_own_reason() -> None:
    err = RetentionNotDeclared("get_version_record")
    assert isinstance(err, CoherenceError)
    assert not isinstance(err, NotImplementedError)
    assert err.reason == RETENTION_NOT_DECLARED_REASON
    assert err.operation == "get_version_record"
    taken = {
        value
        for name, value in vars(exceptions).items()
        if name.endswith("_REASON") and name != "RETENTION_NOT_DECLARED_REASON" and isinstance(value, str)
    }
    assert RETENTION_NOT_DECLARED_REASON not in taken


def test_retention_not_declared_round_trips_through_pickle() -> None:
    err = RetentionNotDeclared("retain_versions")
    back = pickle.loads(pickle.dumps(err))
    assert type(back) is RetentionNotDeclared
    assert (back.operation, back.reason) == ("retain_versions", RETENTION_NOT_DECLARED_REASON)
    assert str(back) == str(err)


@pytest.mark.parametrize("name", ["BACKEND_BIND_REFUSED_REASON", "BACKEND_INCOMPLETE_REASON"])
def test_the_bind_refusal_reasons_are_new(name: str) -> None:
    taken = {
        value
        for other, value in vars(exceptions).items()
        if other.endswith("_REASON") and other != name and isinstance(value, str)
    }
    assert getattr(exceptions, name) not in taken
