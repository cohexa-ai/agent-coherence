# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A sample executor beside a coordinator that runs as a service.

It pays a list of refunds, one row of a Postgres table each. For every refund it
reads the limit, begins the action's key at the coordinator, writes the row and
settles the key from what the table then shows. Run it twice and the second run
writes nothing: the key of every refund it paid was begun before.

The coordinator can restart under it. The volume it had is then of no use, so it
builds a new one and goes on with the next refund. A key whose settle was lost
stays ``unknown``, and the executor never writes under that key again.
"""

from __future__ import annotations

import hashlib
import os
import time
from collections.abc import Iterator
from pathlib import Path

import psycopg

from ccs.adapters import CoherentVolume
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import CommitUnconfirmed, CoordinatorUnreachable
from ccs.core.types import EffectBeginRefused, EffectSettleRefused

WORKSPACE = Path(os.environ.get("WORKSPACE", "/workspace"))
LIMIT = "policy/refund-limit.txt"
AMOUNTS = (40, 75, 120, 15, 60)
PAUSE_SEC = float(os.environ.get("PAUSE_SEC", "2"))


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def attached_volumes() -> Iterator[CoherentVolume]:
    """A volume each time one is asked for, once the coordinator answers. No
    volume starts a coordinator here: the workspace is served by the service."""
    while True:
        try:
            volume = CoherentVolume(WORKSPACE, managed=("policy/**",))
        except CoordinatorUnreachable:
            print("waiting for the coordinator", flush=True)
            time.sleep(1)
            continue
        yield volume


def pay(volume: CoherentVolume, records: psycopg.Connection, key: str, amount: int) -> str:
    """Pay one refund, and say what became of it."""
    limit, read = volume.read_for_basis(LIMIT)
    if amount > int(limit):
        return f"over the limit of {int(limit)}, not paid"
    begun = volume.effect_begin(
        key, payload_digest=digest(f"refund {amount}"), basis_members=[EffectBasisMember(**read.to_wire())]
    )
    if isinstance(begun, EffectBeginRefused):
        return f"not paid now: {begun.reason}"
    if not begun.durable:
        return "not paid: the coordinator would forget the key when it stops"
    # The table keeps one row for a key, whoever sends it.
    records.execute("INSERT INTO refunds VALUES (%s, %s) ON CONFLICT (action_key) DO NOTHING", (key, amount))
    row = records.execute("SELECT action_key, amount FROM refunds WHERE action_key = %s", (key,)).fetchone()
    if row != (key, amount):
        # The table does not show this payment, so nothing confirms it: leave the key unknown.
        return f"not settled: for this key the table shows {row}"
    settled = volume.effect_settle(key, settled_as="confirmed", evidence_digest=digest(repr(row)))
    if isinstance(settled, EffectSettleRefused):
        return f"paid {amount}, not settled: {settled.reason}"
    return f"paid {amount}"


def main() -> None:
    volumes = attached_volumes()
    volume = next(volumes)
    with psycopg.connect(os.environ["RECORDS_URL"], autocommit=True) as records:
        records.execute("CREATE TABLE IF NOT EXISTS refunds (action_key text PRIMARY KEY, amount integer NOT NULL)")
        for number, amount in enumerate(AMOUNTS, start=1):
            key = f"demo/refund-{number}"
            try:
                print(f"{key}: {pay(volume, records, key, amount)}", flush=True)
            except (CoordinatorUnreachable, CommitUnconfirmed) as exc:
                print(f"{key}: left as it is, the coordinator went away ({type(exc).__name__})", flush=True)
                volume = next(volumes)
            time.sleep(PAUSE_SEC)
        paid = records.execute("SELECT count(*), sum(amount) FROM refunds").fetchone()
    print(f"the table holds {paid[0]} refunds, {paid[1]} in total", flush=True)


if __name__ == "__main__":
    main()
