# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's session family: the pinned cuts and owner rows the store
keys by the SHA-256 of a session's token, captured, read, listed and released
one call each."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Any
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._wire import _Call, _hex, _key, _Kind, _require_int
from ccs.coordinator.registry_protocol import CaptureResult
from ccs.core.exceptions import UNKNOWN_ARTIFACT_REASON
from ccs.core.types import VersionedReadRejection

_CALL_SESSION_CUT = "SELECT artifact_id, version FROM {sch}.session_cut(%s, %s)"
_CALL_SESSION_OWNER = "SELECT owner, created_at_tick FROM {sch}.session_owner(%s, %s)"
_CALL_SESSION_HANDLES = "SELECT reap_handle, owner, created_at_tick FROM {sch}.session_handles(%s)"
_CALL_SESSION_TOTAL = "SELECT {sch}.session_total(%s)"
_CALL_RELEASE_SESSION = "SELECT {sch}.release_session(%s, %s)"
_CALL_CAPTURE = (
    "SELECT missing, cut_ids, cut_versions FROM {sch}.capture_version_vector(%s, %s, %s, %s, %s)"
)


def _token_bytes(token: object) -> bytes:
    """The token as the UTF-8 it is hashed from. Postgres text cannot hold a
    NUL; the token itself stays out of the message, since it is a bearer
    value."""
    if not isinstance(token, str) or "\x00" in token:
        raise ValueError("unusable session token")
    try:
        return token.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("unusable session token") from None


class SessionHandle(str):
    """A session named by its reap handle rather than its token, as
    :meth:`PostgresArtifactRegistry.all_session_meta` lists a session that
    registry did not capture. ``release_session`` releases the session it
    names; a read under it finds nothing. Recognised by type, never by its
    text, so a string that arrives from a caller is always read as a token."""

    __slots__ = ()


def _session_key(token: str) -> str:
    """What the store keys a session by: the SHA-256 of its token, so the
    token itself never reaches the store."""
    return hashlib.sha256(_token_bytes(token)).hexdigest()


def _reap_handle(key: str) -> str:
    """What the store lists a session by: the SHA-256 of its key's bytes,
    matching the store's own generated column."""
    return hashlib.sha256(bytes.fromhex(key)).hexdigest()


def _unknown_artifact_rejection(missing: str, epoch: str) -> VersionedReadRejection:
    return VersionedReadRejection(
        reason=UNKNOWN_ARTIFACT_REASON,
        artifact_id=UUID(hex=missing),
        requested_version=0,
        current_version=None,
        coordinator_epoch=epoch,
    )


class _SessionMixin(_ConnectionMixin):
    """The session members. The composing class's constructor starts
    ``_captured`` empty."""

    # Reap handle to token, for the sessions this registry captured, so its
    # enumeration names them by token as the shipped registries do.
    _captured: dict[str, str]

    def _read_session(self, template: str, session_token: str) -> list[tuple[Any, ...]]:
        # Not labelled with the token: an error names no bearer value.
        key = _session_key(session_token)
        return self._run(_Call(_Kind.READ, None, self._sql(template), (self._config.tenant, key)))

    def capture_version_vector(
        self,
        read_set: Iterable[UUID],
        session_token: str,
        *,
        owner: UUID | None = None,
        created_at_tick: int | None = None,
    ) -> CaptureResult:
        """Pin a consistent cut of ``read_set`` under ``session_token`` and,
        given an ``owner``, bind the session to it, in one call: the cut is one
        read, so it never mixes a batch's members from before and after it. A
        missing artifact returns ``VersionedReadRejection`` naming the lowest
        missing id, and nothing is written.

        The coordinator epoch is read first, in the same hold, so
        ``coordinator_epoch`` then answers a number no later than the cut: an
        advance between the two leaves the cut with the number before it."""
        session_key = _session_key(session_token)
        keys = sorted({_key(artifact_id) for artifact_id in read_set})
        tick = None if created_at_tick is None else _require_int("created_at_tick", created_at_tick)
        params = (session_key, keys, _hex(owner), tick)
        with self._lock:
            epoch = self._refresh_epoch()
            ((missing, ids, versions),) = self._mutate(_CALL_CAPTURE, [UUID(hex=key) for key in keys], params)
            # Only a session with an owner row is ever listed, so only its
            # token is worth keeping.
            if missing is None and owner is not None:
                self._captured[_reap_handle(session_key)] = session_token
        if missing is not None:
            return _unknown_artifact_rejection(missing, epoch)
        return {UUID(hex=member): version for member, version in zip(ids or (), versions or ())}

    def get_session_cut(self, session_token: str) -> dict[UUID, int] | None:
        """The session's pinned versions, or None when it has no pins."""
        rows = self._read_session(_CALL_SESSION_CUT, session_token)
        return {UUID(hex=member): version for member, version in rows} or None

    def get_session_meta(self, session_token: str) -> tuple[UUID, int] | None:
        """The session's owner and creation tick, or None when it has none."""
        rows = self._read_session(_CALL_SESSION_OWNER, session_token)
        return (UUID(hex=rows[0][0]), rows[0][1]) if rows else None

    def release_session(self, session_token: str) -> None:
        """Drop the session's pins and owner row in one call; an unknown
        token or handle changes nothing. Takes a token, or a
        :class:`SessionHandle` from :meth:`all_session_meta`."""
        if isinstance(session_token, SessionHandle):
            handle = str(session_token)
        else:
            handle = _reap_handle(_session_key(session_token))
        with self._lock:
            self._mutate(_CALL_RELEASE_SESSION, None, (handle,))
            self._captured.pop(handle, None)

    def all_session_meta(self) -> dict[str, tuple[UUID, int]]:
        """Every session with an owner in this tenant, as ``{name: (owner,
        created_at_tick)}``. A session this registry captured is named by its
        token; any other by a :class:`SessionHandle`, since the store keeps no
        token to return."""
        with self._lock:
            rows = self._read(_CALL_SESSION_HANDLES)
            # Forget the tokens of sessions released elsewhere, so the map
            # stays bounded by the sessions the store still holds.
            listed = {handle for handle, _, _ in rows}
            self._captured = {handle: token for handle, token in self._captured.items() if handle in listed}
            return {self._session_name(handle): (UUID(hex=owner), tick) for handle, owner, tick in rows}

    def _session_name(self, handle: str) -> str:
        return self._captured.get(handle) or SessionHandle(handle)

    def session_count(self) -> int:
        """How many sessions in this tenant have an owner row."""
        ((count,),) = self._read(_CALL_SESSION_TOTAL)
        return count
