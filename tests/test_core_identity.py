# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for ccs.core.identity.artifact_uuid, which CCSStore and ccs-diagnose
both derive their artifact ids from.
"""

from __future__ import annotations

import itertools
import uuid

import pytest

from ccs.core.identity import artifact_uuid
from tests.identity_helpers import OverridingStr, StrMember

# Tokens that look like separators, lengths and prefixes. The pinned literals
# and _TEXTS hold what these do not tell apart, such as a length counted in
# characters, or upper and lower case.
_TOKENS = (
    "", "a", "b", "0:", "1:a", ":", "a:", ":a", "a:b", "\\", "v2", "0", "1",
    "a\uff1ab", "\u00e9", "branch:to:a",
)

# Ordinary text that a normalisation would change: case, spaces, accents.
_TEXTS = (
    "plan", "Plan", " plan", "plan ", " ", "caf\u00e9", "cafe\u0301", "src/app-v1.2 x_y",
)


def _uuid5(name: str) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, name)


def test_artifact_uuid_deterministic_for_same_scope_and_key() -> None:
    """Same (scope, key) yields the same UUIDv5 across calls."""
    first = artifact_uuid("langgraph", "messages")
    second = artifact_uuid("langgraph", "messages")
    assert first == second
    assert isinstance(first, uuid.UUID)
    assert first.version == 5


def test_artifact_uuid_different_for_different_keys() -> None:
    """Different keys under the same scope yield different UUIDs."""
    first = artifact_uuid("langgraph", "messages")
    second = artifact_uuid("langgraph", "scratchpad")
    assert first != second


def test_artifact_uuid_different_for_different_scopes() -> None:
    """Same key under different scopes yields different UUIDs."""
    first = artifact_uuid("langgraph", "messages")
    second = artifact_uuid("crewai", "messages")
    assert first != second


def test_artifact_uuid_empty_scope_permitted() -> None:
    """Empty scope is permitted; produces a deterministic UUID distinct from non-empty scopes."""
    first = artifact_uuid("", "messages")
    second = artifact_uuid("", "messages")
    assert first == second
    assert first != artifact_uuid("langgraph", "messages")


def test_artifact_uuid_unicode_key_deterministic() -> None:
    """Unicode keys produce deterministic UUIDs (no encoding-related drift)."""
    first = artifact_uuid("langgraph", "メッセージ")
    second = artifact_uuid("langgraph", "メッセージ")
    assert first == second


def test_artifact_uuid_keeps_a_colon_in_a_label_apart_from_a_nested_label() -> None:
    """A ``:`` in a label or in the key belongs to that field. Only in a ``str``
    scope does it separate labels."""
    ids = {
        artifact_uuid(("a:b",), "c"),
        artifact_uuid(("a",), "b:c"),
        artifact_uuid(("a", "b"), "c"),
    }
    assert len(ids) == 3
    assert artifact_uuid("a:b", "c") != artifact_uuid("a", "b:c")
    assert artifact_uuid("a:b", "c") == artifact_uuid(("a", "b"), "c")


def test_artifact_uuid_matches_pre_refactor_ccsstore_format() -> None:
    """The scope ``graph:thread`` with the key ``messages`` has the id
    ``uuid5(NAMESPACE_URL, 'ccs-artifact:graph:thread:messages')``."""
    scope_str = "graph:thread"
    key = "messages"
    expected = uuid.uuid5(uuid.NAMESPACE_URL, f"ccs-artifact:{scope_str}:{key}")
    assert artifact_uuid(scope_str, key) == expected


def test_artifact_uuid_gives_distinct_ids_to_distinct_pairs() -> None:
    """No two pairs have one id, and a pair has its plain-form id exactly when
    its labels and key are all non-empty and free of ``:``."""
    pairs = [
        (scope, key)
        for size in range(4)
        for scope in itertools.product(_TOKENS, repeat=size)
        for key in _TOKENS
    ]
    ids = [artifact_uuid(scope, key) for scope, key in pairs]

    assert len(pairs) == 69_904
    assert len(set(ids)) == len(pairs)
    assert [artifact_uuid(scope, key) for scope, key in pairs] == ids
    for (scope, key), found in zip(pairs, ids):
        is_plain = all(field and ":" not in field for field in (*scope, key))
        plain_id = _uuid5("ccs-artifact:" + ":".join(scope) + ":" + key)
        assert (found == plain_id) is is_plain, (scope, key)


def test_artifact_uuid_reads_labels_and_keys_as_they_are() -> None:
    """Case, spaces and the Unicode form are part of a label and of a key."""
    scopes = [(label,) for text in _TEXTS for label in (text, text + ":")]
    ids = {artifact_uuid(scope, key) for scope in scopes for key in _TEXTS}

    assert len(ids) == len(scopes) * len(_TEXTS)
    for text in _TEXTS:
        assert artifact_uuid((text,), text) == _uuid5(f"ccs-artifact:{text}:{text}")


@pytest.mark.parametrize(
    ("one", "other"),
    [
        pytest.param((("x",), "1:a"), (("x", "a"), ""), id="length-before-the-key"),
        pytest.param((("",), "a"), (("v2", "0", "1"), "a"), id="prefix-no-plain-pair-spells"),
        pytest.param((("1:b8:ccccc",), "k"), (("", "b"), "ccccc1:k"), id="every-digit-of-a-length"),
    ],
)
def test_artifact_uuid_reads_each_length_and_prefix_one_way(one, other) -> None:
    """Each row's two pairs have distinct ids. The row id names the rule that
    keeps them apart."""
    assert artifact_uuid(*one) != artifact_uuid(*other)


@pytest.mark.parametrize(
    ("scope", "key", "name"),
    [
        (("a:b",), "c", "ccs-artifact-v2:3:a:b1:c"),
        (("a",), "b:c", "ccs-artifact-v2:1:a3:b:c"),
        ("a::b", "k", "ccs-artifact-v2:1:a0:1:b1:k"),
        (("",), "k", "ccs-artifact-v2:0:1:k"),
        ("", "k", "ccs-artifact-v2:0:1:k"),
        (("", ""), "k", "ccs-artifact-v2:0:0:1:k"),
        (("a", ""), "k", "ccs-artifact-v2:1:a0:1:k"),
        (("", "a"), "k", "ccs-artifact-v2:0:1:a1:k"),
        (("a",), "", "ccs-artifact-v2:1:a0:"),
        ((), "", "ccs-artifact-v2:0:"),
        (("a",), "branch:to:a", "ccs-artifact-v2:1:a11:branch:to:a"),
        (("langgraph",), "branch:to:agent", "ccs-artifact-v2:9:langgraph15:branch:to:agent"),
        (("\u00e9",), "x:\U0001d11e", "ccs-artifact-v2:2:\u00e96:x:\U0001d11e"),
    ],
)
def test_artifact_uuid_pins_the_length_prefixed_form(scope, key, name) -> None:
    """Each label and the key follow their length in UTF-8 bytes."""
    assert artifact_uuid(scope, key) == _uuid5(name)


@pytest.mark.parametrize(
    ("scope", "key", "name"),
    [
        ((), "k", "ccs-artifact::k"),
        ("a:b", "c", "ccs-artifact:a:b:c"),
        ("a:b:c", "k", "ccs-artifact:a:b:c:k"),
        (("a",), "k\uff1ab", "ccs-artifact:a:k\uff1ab"),
    ],
)
def test_artifact_uuid_pins_the_plain_form(scope, key, name) -> None:
    """Only U+003A separates, and the empty tuple with a plain key is plain."""
    assert artifact_uuid(scope, key) == _uuid5(name)


@pytest.mark.parametrize(
    ("scope", "labels"),
    [
        ("", ("",)),
        (":", ("", "")),
        ("graph:thread", ("graph", "thread")),
        ("a:b:c", ("a", "b", "c")),
        ("a::b", ("a", "", "b")),
    ],
)
def test_a_string_scope_is_its_colon_separated_labels(scope, labels) -> None:
    assert artifact_uuid(scope, "k") == artifact_uuid(labels, "k")


def test_artifact_uuid_tells_empty_scopes_apart() -> None:
    assert len({artifact_uuid(scope, "k") for scope in ((), ("",), ("", ""))}) == 3


@pytest.mark.parametrize(
    ("scope", "key", "same_as"),
    [
        pytest.param((StrMember.X,), "k", (("x",), "k"), id="enum-label-plain"),
        pytest.param((StrMember.X,), "b:c", (("x",), "b:c"), id="enum-label-prefixed"),
        pytest.param(("a",), StrMember.K, (("a",), "k"), id="enum-key"),
        pytest.param((OverridingStr("a"),), "k", (("a",), "k"), id="label-plain"),
        pytest.param(("a",), OverridingStr("k"), (("a",), "k"), id="key-plain"),
        pytest.param((OverridingStr("a:b"),), "c", (("a:b",), "c"), id="label-prefixed"),
        pytest.param(("a",), OverridingStr("b:c"), (("a",), "b:c"), id="key-prefixed"),
        pytest.param(StrMember.A_COLON_B, "k", (("a", "b"), "k"), id="enum-scope"),
        pytest.param(OverridingStr("a:b"), "k", (("a", "b"), "k"), id="scope"),
    ],
)
def test_artifact_uuid_reads_a_string_subclass_by_its_value(scope, key, same_as) -> None:
    """Whatever the subclass overrides, its characters decide the id."""
    assert artifact_uuid(scope, key) == artifact_uuid(*same_as)


@pytest.mark.parametrize(
    ("scope", "key", "message"),
    [
        (("a",), 1, "artifact key must be a str, not int"),
        ((1,), "k", "artifact scope label must be a str, not int"),
        (("a", None), "k", "artifact scope label must be a str, not NoneType"),
        ((("a",),), "k", "artifact scope label must be a str, not tuple"),
        (["a"], "k", "artifact scope must be a str or a tuple of str, not list"),
        (None, "k", "artifact scope must be a str or a tuple of str, not NoneType"),
    ],
)
def test_artifact_uuid_refuses_what_is_not_a_string(scope, key, message) -> None:
    with pytest.raises(TypeError, match=message):
        artifact_uuid(scope, key)


@pytest.mark.parametrize("key", ["\ud800", "b:\ud800"])
def test_artifact_uuid_refuses_a_lone_surrogate(key) -> None:
    """UTF-8 has no bytes for it, in either form."""
    with pytest.raises(UnicodeEncodeError):
        artifact_uuid(("a",), key)
