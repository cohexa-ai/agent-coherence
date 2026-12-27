# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's caller principals: the first principal claimed for an
identity, bound and read back one call each by naming the identity. The
calling role cannot read the store's principal table, so nothing here lists
identities. No error a call raises carries a principal or a mint nonce."""

from __future__ import annotations

from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._wire import _key

_CALL_BIND_PRINCIPAL = "SELECT bound_principal, bound_nonce FROM {sch}.bind_caller_principal(%s, %s, %s, %s)"
_CALL_GET_PRINCIPAL = "SELECT {sch}.get_caller_principal(%s, %s)"


class _PrincipalMixin(_ConnectionMixin):
    """Binding a caller principal and reading one back."""

    def bind_caller_principal(self, identity: UUID, principal: str, mint_nonce: str) -> tuple[str, str]:
        """Bind ``principal`` and ``mint_nonce`` to ``identity`` on its first
        claim in this tenant, and return the pair bound to it, this claim's
        or an earlier one's, in one call. A claim that meets a concurrent
        first claim on another host waits for it and returns the winner's
        pair. A missing principal or nonce raises ``ValueError`` and binds
        nothing."""
        # Labelled with the identity alone: an error names no secret.
        ((bound, nonce),) = self._mutate(_CALL_BIND_PRINCIPAL, identity, (_key(identity), principal, mint_nonce))
        return (bound, nonce)

    def get_caller_principal(self, identity: UUID) -> str | None:
        """The principal bound to ``identity`` in this tenant, or None when
        it is unclaimed."""
        ((principal,),) = self._read(_CALL_GET_PRINCIPAL, _key(identity))
        return principal
