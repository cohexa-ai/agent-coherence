# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's coordinator epoch: the read of the tenant's number, alone or
with an artifact's row, and the advance, which the store decides and records in
one call. The number this
registry last read, and the checks on it, sit with the connection, which reads
it at every bind."""

from __future__ import annotations

from uuid import UUID

from ccs.coordinator.postgres._connection import _SQL_ARTIFACT_WITH_EPOCH, _ArtifactRow, _ConnectionMixin
from ccs.coordinator.postgres._vocab import EPOCH_REASON_MAX_CHARS
from ccs.coordinator.postgres._wire import PostgresBindingError, _key
from ccs.core.types import Artifact

_CALL_ADVANCE_EPOCH = "SELECT {sch}.advance_epoch(%s, %s)"


def _require_reason(reason: object) -> str:
    """Text the store keeps as given: not blank, no longer than the store's
    bound, with no NUL and nothing UTF-8 cannot carry."""
    if not isinstance(reason, str) or not reason.strip() or "\x00" in reason:
        raise ValueError("the reason must be text that is not blank and holds no NUL")
    if len(reason) > EPOCH_REASON_MAX_CHARS:
        raise ValueError(f"the reason must be at most {EPOCH_REASON_MAX_CHARS} characters, not {len(reason)}")
    try:
        reason.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("the reason must be text UTF-8 can carry") from None
    return reason


class _EpochMixin(_ConnectionMixin):
    """The members of ``CoordinatorEpochStore``."""

    def current_epoch(self) -> str:
        """The tenant's coordinator epoch as the store last committed it, in
        decimal; ``coordinator_epoch`` answers it from then on. A read never
        waits for an advance in flight."""
        with self._lock:
            return self._refresh_epoch()

    def get_artifact_generation_and_epoch(self, artifact_id: UUID) -> tuple[Artifact, int, str] | None:
        """The artifact, its owner generation and the tenant's coordinator
        epoch from one statement, or None when there is no such artifact. The
        number is never newer than the row: one read in a call of its own
        after the row could be."""
        with self._lock:
            rows = self._read(_SQL_ARTIFACT_WITH_EPOCH, _key(artifact_id))
            if not rows:
                return None
            *columns, epoch = rows[0]
            artifact, generation = _ArtifactRow(*columns).as_pair(artifact_id)
            return artifact, generation, self._note_epoch(epoch)

    def advance_epoch(self, reason: str) -> str:
        """Raise the tenant's coordinator epoch in the store, record
        ``reason``, the login and the store's time with it, and return the new
        number in decimal. Another registry on the tenant sees it at its next
        read of the number.

        Nothing retries it. When the answer is lost it raises
        :class:`~ccs.core.exceptions.CasIndeterminate`: the number may have
        risen, and advancing again only raises it further. On a store that
        went back to an earlier state, one advance may still stay below the
        number this registry read before. The advance is kept, and the
        :class:`PostgresBindingError` says so."""
        text = _require_reason(reason)
        with self._lock:
            ((epoch,),) = self._mutate(_CALL_ADVANCE_EPOCH, None, (text,))
            try:
                return self._note_epoch(epoch)
            except PostgresBindingError as exc:
                raise PostgresBindingError(f"the advance to {epoch} was made and recorded, but {exc}") from None
