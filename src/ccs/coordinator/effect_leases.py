"""The live half of an effect lease: when each lease ends, held in memory.

A leased effect record keeps two halves. The store keeps, on the record's own
row, who holds the key: the SHA-256 of the holder's attempt id, the holder's
identity, how often the key was taken over, and the lease's length. This table
keeps when each lease ends. A renewal therefore writes nothing to the store and
never waits for a writer.

**The clock** is this process's monotonic clock, read inside the lock. No
caller's time and no stored timestamp ever decides an expiry.

**An absent end is never an expired one.** A leased key this table has no end
for is held: a full lease runs for it from when it is first noticed, and before
:meth:`EffectLeaseTable.serve` no lease runs at all, because no owner could
have renewed yet.

**Lock order:** the registry's own lock first, then this table's. A renewal of
a key held here takes only this table's lock. No method calls back into a
registry, and nothing here is held across a commit.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from uuid import UUID

from ccs.core.types import EFFECT_LEASE_MIN_SECONDS, EffectAttempt


def attempt_digest(attempt_id: str) -> str:
    """The SHA-256 hex a store keeps of an attempt id, never the id itself."""
    return hashlib.sha256(attempt_id.encode("ascii")).hexdigest()


@dataclass(frozen=True)
class LeaseHolder:
    """Who holds a leased key, as its row says: the identity that began it or
    took it over, how often it was taken over, and the lease's length. The
    attempt id itself is never stored: ``attempt_sha256`` is its digest, and
    stays out of ``repr``."""

    attempt_sha256: str = field(repr=False)
    identity: UUID
    takeovers: int
    lease_seconds: float

    def is_attempt(self, attempt_sha256: str) -> bool:
        """Whether ``attempt_sha256`` is this holder's, in constant time."""
        return hmac.compare_digest(self.attempt_sha256.encode(), attempt_sha256.encode())


def new_attempt(identity: UUID, *, takeovers: int, lease_seconds: float) -> tuple[EffectAttempt, LeaseHolder]:
    """A fresh attempt for the caller, and the holder its row keeps."""
    attempt = EffectAttempt(secrets.token_hex(32), token=takeovers, lease_seconds=lease_seconds)
    return attempt, LeaseHolder(attempt_digest(attempt.attempt_id), identity, takeovers, lease_seconds)


@dataclass(frozen=True)
class Renewed:
    """The lease runs for ``remaining`` seconds from the renewal."""

    remaining: float


@dataclass(frozen=True)
class NotConfirmed:
    """Whether the lease runs on cannot be said now. Ask again."""


@dataclass(frozen=True)
class NotHeldHere:
    """This table does not know the key; its row decides."""


@dataclass(frozen=True)
class Replaced:
    """Another attempt holds the key."""


RenewAnswer = Renewed | NotConfirmed | NotHeldHere | Replaced


@dataclass(frozen=True)
class _Lease:
    holder: LeaseHolder
    # None while no lease runs: noticed before the store began to serve.
    ends_at: float | None
    # A takeover is being committed: neither the old nor the new holder's lease
    # can be reported.
    pending: bool = False


class EffectLeaseTable:
    """When the lease of every leased, unsettled key ends. Thread-safe."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        shortest_seconds: float = EFFECT_LEASE_MIN_SECONDS,
    ) -> None:
        self._clock = clock
        #: The shortest lease this store grants. Lower than the default only in
        #: tests, which cannot wait that long.
        self.shortest_seconds = shortest_seconds
        self._lock = threading.Lock()
        self._leases: dict[str, _Lease] = {}
        self._serving = False
        self._stopped = False
        self._process = os.getpid()

    @property
    def made_here(self) -> bool:
        """``False`` in a forked child of the process that made this table. The
        process it came from does not see what the child's copy grants, and hands
        the key on, so a child leases nothing. Takes no lock: another thread may
        have held it at the fork."""
        return os.getpid() == self._process

    @property
    def serving(self) -> bool:
        with self._lock:
            return self._serving

    @property
    def stopped(self) -> bool:
        """Whether :meth:`stop` was called."""
        with self._lock:
            return self._stopped

    def stop(self) -> None:
        """Confirm no renewal from here on, for good: the store was closed, so
        another process may own it, or it was left inside a transaction it could
        not end, so no row can be trusted until it is reopened."""
        with self._lock:
            self._stopped = True

    def serve(self, holders: Mapping[str, LeaseHolder]) -> None:
        """Start to run leases, and give each of ``holders`` one full lease from
        now. Called when owners can reach the store; calling it again gives
        every one of them a full lease again, and never a shorter one."""
        with self._lock:
            self._serving = True
            for key, holder in holders.items():
                held = self._leases.get(key)
                if held is None or not held.pending:
                    self._leases[key] = self._full(holder)

    def hold(self, key: str, holder: LeaseHolder) -> None:
        """Give ``holder`` one full lease on ``key`` from now, in place of
        whatever this table held: after its begin or its takeover committed."""
        with self._lock:
            self._leases[key] = self._full(holder)

    def drop(self, key: str) -> None:
        """Forget ``key``, before its settle is written: that may commit or not.
        The next question about it reads the row, and whoever holds the key then
        has a full lease."""
        with self._lock:
            self._leases.pop(key, None)

    def end_takeover(self, key: str) -> None:
        """Forget ``key`` if it is still marked as being taken over: its takeover
        ended without a new holder's lease, and may have committed or not. Changes
        nothing after a refusal or after :meth:`hold`, so call it however a
        takeover ends: a mark left behind would keep a live holder from renewing."""
        with self._lock:
            lease = self._leases.get(key)
            if lease is not None and lease.pending:
                del self._leases[key]

    def renew(self, key: str, attempt_sha256: str) -> RenewAnswer:
        """Extend ``key``'s lease to one full length from now, if
        ``attempt_sha256`` holds it. The holder may renew after its own lease
        ended, as long as nobody took the key over. Nothing is confirmed unless
        this table was :attr:`made_here`."""
        if not self.made_here:
            return NotConfirmed()
        with self._lock:
            if self._stopped:
                return NotConfirmed()
            lease = self._leases.get(key)
            if lease is None:
                return NotHeldHere()
            if lease.pending:
                return NotConfirmed()
            if not lease.holder.is_attempt(attempt_sha256):
                return Replaced()
            self._leases[key] = self._full(lease.holder)
            return Renewed(lease.holder.lease_seconds)

    def remaining(self, key: str, holder: LeaseHolder) -> float:
        """How long ``key`` is still held, 0.0 when its lease has ended. A
        ``holder`` this table does not know, or knows as another one, is noticed
        now, and so has a full lease. The caller holds the registry's lock and
        read ``holder`` from the row under it."""
        with self._lock:
            return self._left(self._noticed(key, holder))

    def start_takeover(self, key: str, holder: LeaseHolder) -> float:
        """How long ``key`` is still held, as :meth:`remaining` answers it, and,
        when that is 0.0, mark the key as being taken over in the same hold: as
        two steps, a renewal could land between them and a live holder would be
        replaced. Until :meth:`hold` or :meth:`end_takeover`, no renewal of a
        marked key is confirmed, because the takeover may commit or not."""
        with self._lock:
            lease = self._noticed(key, holder)
            left = self._left(lease)
            if left == 0.0:
                self._leases[key] = replace(lease, pending=True)
            return left

    def _noticed(self, key: str, holder: LeaseHolder) -> _Lease:
        lease = self._leases.get(key)
        if lease is None or lease.holder != holder:
            lease = self._leases[key] = self._full(holder)
        return lease

    def _full(self, holder: LeaseHolder) -> _Lease:
        ends_at = self._clock() + holder.lease_seconds if self._serving else None
        return _Lease(holder, ends_at)

    def _left(self, lease: _Lease) -> float:
        if lease.ends_at is None:
            return lease.holder.lease_seconds
        return max(0.0, lease.ends_at - self._clock())
