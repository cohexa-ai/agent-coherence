# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Artifact identity: a deterministic UUIDv5 for a (scope, key) pair.

CCSStore and ccs-diagnose both derive their artifact ids here, so a pair has
the same id in either.

A scope is a tuple of labels. The id is ``uuid5(NAMESPACE_URL, name)``, and the
name has one of two forms:

- Plain, when the labels and the key are all non-empty and free of ``:``. It is
  ``ccs-artifact:``, the labels joined with ``:``, then ``:`` and the key.
- Length-prefixed, for any other pair. It is ``ccs-artifact-v2:``, then each
  label and the key, each after its own length in UTF-8 bytes and a ``:``. The
  scope ``("a:b",)`` with the key ``c`` gives ``ccs-artifact-v2:3:a:b1:c``.

A name of either form reads back to one pair only, and no plain name starts
with the prefix of the other form, so distinct pairs have distinct names.
"""

from __future__ import annotations

import uuid

__all__ = ["artifact_uuid"]


def artifact_uuid(scope: str | tuple[str, ...], key: str) -> uuid.UUID:
    """Return the deterministic UUIDv5 of a (scope, key) pair.

    The id is stable across processes on one release. Releases up to 0.17.1
    supported a string scope only, and gave a tuple the id of its printed form.
    They also gave a different id to a pair outside the plain form, which the
    module describes, and to a string subclass that formats differently from its
    value.

    Args:
        scope: The scope's labels as a tuple. A string is read as its
            ``:``-separated labels, so ``"graph:thread"`` means
            ``("graph", "thread")`` and ``""`` means ``("",)``. Pass the tuple
            whenever a label may contain ``:``.
        key: Top-level state-key name or artifact identifier.

    A ``str`` subclass, such as a ``(str, Enum)`` member, is read by its string
    value.

    Raises:
        TypeError: ``scope`` is neither a string nor a tuple, or a label or
            ``key`` is not a string.
        UnicodeEncodeError: A label or ``key`` holds a lone surrogate, which has
            no UTF-8 form.
    """
    is_plain, text = _encode(scope, key)
    prefix = "ccs-artifact:" if is_plain else "ccs-artifact-v2:"
    return uuid.uuid5(uuid.NAMESPACE_URL, prefix + text)


def _artifact_name(scope: str | tuple[str, ...], key: str) -> str:
    """Return the registry name of a CCSStore item, one-to-one with its id.

    A plain pair is named by its labels and key joined with ``:``, any other by
    ``:`` and its length-prefixed text. A CCSStore scope has at least one label,
    so no joined name starts with ``:``.
    """
    is_plain, text = _encode(scope, key)
    return text if is_plain else ":" + text


def _check_scope(scope: object) -> None:
    """Raise ``TypeError`` unless ``scope`` is a string or a tuple of strings."""
    if isinstance(scope, str):
        return
    if not isinstance(scope, tuple):
        raise TypeError(
            f"artifact scope must be a str or a tuple of str, not {type(scope).__name__}"
        )
    for label in scope:
        if not isinstance(label, str):
            raise TypeError(f"artifact scope label must be a str, not {type(label).__name__}")


def _encode(scope: str | tuple[str, ...], key: str) -> tuple[bool, str]:
    """Return whether the pair is plain, and its text in that form."""
    _check_scope(scope)
    if not isinstance(key, str):
        raise TypeError(f"artifact key must be a str, not {type(key).__name__}")
    # A subclass can override any method used below, so take its value first.
    key = str.__str__(key)
    if isinstance(scope, str):
        labels = str.__str__(scope).split(":")
    else:
        labels = [str.__str__(label) for label in scope]
    fields = (*labels, key)
    if all(field and ":" not in field for field in fields):
        return True, ":".join(labels) + ":" + key
    return False, "".join(_length_prefixed(field) for field in fields)


def _length_prefixed(field: str) -> str:
    return str(len(field.encode("utf-8"))) + ":" + field
