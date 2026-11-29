# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's artifact lifecycle: what the store answers for an artifact's
body. The store keeps content hashes, not bodies, as the SQLite registry
does: a registered artifact's body reads as empty bytes, and a version's body
is refused, since no version is retained."""

from __future__ import annotations

from typing import NoReturn
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._wire import _key
from ccs.core.exceptions import RetentionNotDeclared

_SQL_ARTIFACT_EXISTS = "SELECT 1 FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"


class _LifecycleMixin(_ConnectionMixin):
    """The body reads of a store that keeps hashes only."""

    def get_content(self, artifact_id: UUID) -> bytes | None:
        """Empty bytes for an artifact this tenant has, None for any other:
        the store keeps no bodies, so empty bytes stand for the body."""
        return b"" if self._read(_SQL_ARTIFACT_EXISTS, _key(artifact_id)) else None

    def get_content_at_version(self, artifact_id: UUID, version: int) -> NoReturn:
        """Refused: no version's body is retained. Raises
        :class:`~ccs.core.exceptions.RetentionNotDeclared` before any
        statement, so it takes neither the lock nor the connection."""
        raise RetentionNotDeclared("get_content_at_version")

    def get_version_record(self, artifact_id: UUID, version: int) -> NoReturn:
        """Refused: no version's body is retained. Raises
        :class:`~ccs.core.exceptions.RetentionNotDeclared` before any
        statement, so it takes neither the lock nor the connection."""
        raise RetentionNotDeclared("get_version_record")
