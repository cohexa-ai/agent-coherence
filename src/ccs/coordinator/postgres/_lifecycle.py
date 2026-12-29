# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's artifact lifecycle: registering, resolving and removing an
artifact, each one call to the store, the reads that find one, and what the
store answers for an artifact's body. The store keeps content hashes, not
bodies, as the SQLite registry does: a registered artifact's body reads as
empty bytes, and a version's body is refused, since no version is retained."""

from __future__ import annotations

from typing import NoReturn
from uuid import UUID, uuid4

from ccs.coordinator.fold_merge import NameKind
from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._wire import _key, _require_int
from ccs.core.exceptions import RetentionNotDeclared
from ccs.core.types import Artifact

_SQL_ARTIFACT_EXISTS = "SELECT 1 FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"
_SQL_ARTIFACT_IDS = "SELECT artifact_id FROM {sch}.artifacts WHERE tenant_id = %s"
_SQL_ARTIFACT_BY_NAME = "SELECT artifact_id FROM {sch}.artifacts WHERE tenant_id = %s AND name = %s"

_CALL_REGISTER = "SELECT {sch}.register_artifact(%s, %s, %s, %s, %s, %s)"
_CALL_REMOVE = "SELECT {sch}.remove_artifact(%s, %s)"
_CALL_RESOLVE = "SELECT {sch}.resolve_or_register(%s, %s, %s, %s)"
_CALL_FIRST_CONTENT = "SELECT {sch}.record_first_content(%s, %s, %s, %s)"


class _LifecycleMixin(_ConnectionMixin):
    """Registration, resolution and removal, the reads that find an artifact,
    and the body reads of a store that keeps hashes only."""

    # -- registration -------------------------------------------------------------

    def register_artifact(self, artifact: Artifact, content: str) -> None:
        """Register ``artifact`` at its version, in one call. Its owner
        generation starts at 0 for a name never removed in this tenant, and
        one above the last generation the name reached otherwise. Raises
        ``ValueError``, writing nothing, when a live artifact has the id or
        the name, or the id was removed. ``content`` is accepted and unused:
        the store keeps the hash, not the body."""
        size = None if artifact.size_tokens is None else _require_int("size_tokens", artifact.size_tokens)
        version = _require_int("version", artifact.version)
        params = (_key(artifact.id), artifact.name, version, artifact.content_hash, size)
        self._mutate(_CALL_REGISTER, artifact.id, params)

    def resolve_or_register(
        self,
        parent_rel_path: str,
        content_hash: str,
        *,
        initial_owner: UUID | None = None,
        key: str | None = None,
        disk_spelling: str | None = None,
        name_kind: NameKind = "file",
    ) -> UUID:
        """The id of the live artifact named ``parent_rel_path``, or of a new
        one registered under that name at version 1, decided in one call
        under the name's lock, so two coordinators resolving one new name get
        one id. The name is matched exactly as given: ``key``,
        ``disk_spelling`` and ``name_kind`` are accepted and unused, as on a
        SQLite registry with no fold index, and ``initial_owner`` grants
        nothing, as there."""
        del initial_owner, key, disk_spelling, name_kind
        ((found,),) = self._mutate(_CALL_RESOLVE, parent_rel_path, (uuid4().hex, parent_rel_path, content_hash))
        return UUID(hex=found)

    def record_first_content(self, artifact_id: UUID, *, reader: UUID, content_hash: str) -> bool:
        """Record ``content_hash`` on an artifact registered without one, from
        a read by ``reader``, and return whether this call did. Decided and
        written in one call under the artifact's anchor, on the conditions
        :meth:`SqliteExtended.record_first_content` lists. False, writing
        nothing, when one is not met or the store does not have the artifact."""
        params = (_key(artifact_id), _key(reader), content_hash)
        ((recorded,),) = self._mutate(_CALL_FIRST_CONTENT, artifact_id, params)
        return bool(recorded)

    def remove_artifact(self, artifact_id: UUID) -> None:
        """Remove the artifact with its agent rows, commit tokens and transfer
        record, in one call that waits out every writer already holding it;
        an unknown id changes nothing. Its name keeps the generation it
        reached and its id is never registered again. Session pins and
        checkpoint members that name it stay."""
        self._mutate(_CALL_REMOVE, artifact_id, (_key(artifact_id),))

    # -- reads ----------------------------------------------------------------------

    def has_artifact(self, artifact_id: UUID) -> bool:
        """Whether this tenant has the artifact."""
        return bool(self._read(_SQL_ARTIFACT_EXISTS, _key(artifact_id)))

    def artifact_ids(self) -> list[UUID]:
        """Every artifact id this tenant has, in no set order."""
        return [UUID(hex=row_id) for (row_id,) in self._read(_SQL_ARTIFACT_IDS)]

    def lookup_artifact_id_by_name(
        self,
        parent_rel_path: str,
        *,
        key: str | None = None,
        disk_spelling: str | None = None,
        name_kind: NameKind = "file",
    ) -> UUID | None:
        """The id of the live artifact named exactly ``parent_rel_path``, or
        None; the fold arguments are accepted and unused, as in
        :meth:`resolve_or_register`."""
        del key, disk_spelling, name_kind
        rows = self._read(_SQL_ARTIFACT_BY_NAME, parent_rel_path)
        return UUID(hex=rows[0][0]) if rows else None

    # -- bodies -----------------------------------------------------------------------

    def get_content(self, artifact_id: UUID) -> bytes | None:
        """Empty bytes for an artifact this tenant has, None for any other:
        the store keeps no bodies, so empty bytes stand for the body."""
        return b"" if self.has_artifact(artifact_id) else None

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
