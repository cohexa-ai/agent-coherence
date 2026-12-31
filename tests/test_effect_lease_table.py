"""The in-memory half of an effect lease: when each lease ends."""

from __future__ import annotations

import threading
from uuid import UUID

import pytest

from ccs.coordinator.effect_leases import (
    EffectLeaseTable,
    LeaseHolder,
    NotConfirmed,
    NotHeldHere,
    Renewed,
    Replaced,
)

KEY = "billing/invoice-0042/charge"
OWNER = LeaseHolder("a" * 64, UUID(int=1), takeovers=0, lease_seconds=30.0)
TAKER = LeaseHolder("b" * 64, UUID(int=2), takeovers=1, lease_seconds=30.0)


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def table(clock: Clock) -> EffectLeaseTable:
    table = EffectLeaseTable(clock=clock)
    table.serve({})
    return table


def test_a_held_key_runs_down_and_ends_at_zero(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 12
    assert table.remaining(KEY, OWNER) == 18.0
    clock.now += 100
    assert table.remaining(KEY, OWNER) == 0.0


def test_a_renewal_gives_a_full_lease_from_the_renewal(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 20
    assert table.renew(KEY, OWNER.attempt_sha256) == Renewed(30.0)
    clock.now += 20
    assert table.remaining(KEY, OWNER) == 10.0


def test_the_holder_renews_after_its_own_lease_ended(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    assert table.renew(KEY, OWNER.attempt_sha256) == Renewed(30.0)
    assert table.remaining(KEY, OWNER) == 30.0


def test_a_replaced_holder_is_refused_and_does_not_extend_the_lease(table, clock):
    table.hold(KEY, TAKER)
    clock.now += 20
    assert table.renew(KEY, OWNER.attempt_sha256) == Replaced()
    assert table.remaining(KEY, TAKER) == 10.0


def test_an_absent_end_is_never_an_expired_one(table, clock):
    clock.now += 10_000
    assert table.remaining(KEY, OWNER) == 30.0
    clock.now += 30
    assert table.remaining(KEY, OWNER) == 0.0


def test_no_lease_runs_before_the_store_serves(clock):
    table = EffectLeaseTable(clock=clock)
    table.hold(KEY, OWNER)
    clock.now += 10_000
    assert table.remaining(KEY, OWNER) == 30.0
    table.serve({KEY: OWNER})
    clock.now += 29
    assert table.remaining(KEY, OWNER) == 1.0


def test_serving_again_gives_every_holder_a_full_lease_again(table, clock):
    table.serve({KEY: OWNER})
    clock.now += 29
    table.serve({KEY: OWNER})
    assert table.remaining(KEY, OWNER) == 30.0


def test_serving_leaves_a_takeover_under_way_alone(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    assert table.start_takeover(KEY, OWNER) == 0.0
    table.serve({KEY: OWNER})
    assert table.renew(KEY, OWNER.attempt_sha256) == NotConfirmed()


def test_a_dropped_key_is_not_known_and_then_meets_a_full_lease(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    table.drop(KEY)
    assert table.renew(KEY, OWNER.attempt_sha256) == NotHeldHere()
    assert table.remaining(KEY, OWNER) == 30.0


def test_dropping_an_unknown_key_changes_nothing(table):
    table.drop(KEY)
    assert table.renew(KEY, OWNER.attempt_sha256) == NotHeldHere()


def test_a_takeover_under_way_confirms_nobody(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    assert table.start_takeover(KEY, OWNER) == 0.0
    assert table.renew(KEY, OWNER.attempt_sha256) == NotConfirmed()
    assert table.renew(KEY, TAKER.attempt_sha256) == NotConfirmed()


def test_a_committed_takeover_starts_the_takers_own_lease(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    assert table.start_takeover(KEY, OWNER) == 0.0
    table.hold(KEY, TAKER)
    assert table.renew(KEY, OWNER.attempt_sha256) == Replaced()
    assert table.remaining(KEY, TAKER) == 30.0


def test_a_live_lease_is_neither_taken_nor_marked(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 10
    assert table.start_takeover(KEY, OWNER) == 20.0
    clock.now += 5
    assert table.remaining(KEY, OWNER) == 15.0, "asking to take a live key over does not extend its lease"
    assert table.renew(KEY, OWNER.attempt_sha256) == Renewed(30.0)


def test_a_renewal_cannot_land_between_the_expiry_check_and_the_mark(table, clock):
    """The clock is read inside the hold that also marks the key. A renewal
    that arrives while it is read waits, and then finds the key marked."""
    table.hold(KEY, OWNER)
    clock.now += 31
    answers = []
    renewal = threading.Thread(target=lambda: answers.append(table.renew(KEY, OWNER.attempt_sha256)))
    read_clock = table._clock

    def renew_while_the_clock_is_read() -> float:
        table._clock = read_clock
        renewal.start()
        renewal.join(timeout=0.2)
        return read_clock()

    table._clock = renew_while_the_clock_is_read
    assert table.start_takeover(KEY, OWNER) == 0.0
    renewal.join(timeout=5)
    assert answers == [NotConfirmed()]


def test_a_takeover_that_raised_leaves_the_key_with_a_full_lease(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    assert table.start_takeover(KEY, OWNER) == 0.0
    table.end_takeover(KEY)
    assert table.renew(KEY, OWNER.attempt_sha256) == NotHeldHere()
    assert table.remaining(KEY, TAKER) == 30.0


def test_a_holder_the_row_no_longer_names_never_decides(table, clock):
    table.hold(KEY, OWNER)
    clock.now += 31
    assert table.remaining(KEY, TAKER) == 30.0


def test_a_stopped_table_confirms_no_key(table):
    table.hold(KEY, OWNER)
    table.stop()
    assert table.stopped
    assert table.renew(KEY, OWNER.attempt_sha256) == NotConfirmed()
    assert table.renew("another/key", OWNER.attempt_sha256) == NotConfirmed()


def test_a_holder_never_shows_its_digest():
    assert "a" * 64 not in repr(OWNER)


@pytest.mark.parametrize("ended", ["refused", "stored"])
def test_the_end_of_a_refused_or_a_stored_takeover_changes_no_lease(table, clock, ended):
    table.hold(KEY, OWNER)
    clock.now += 20
    if ended == "refused":
        assert table.start_takeover(KEY, OWNER) == 10.0
    else:
        clock.now += 11
        assert table.start_takeover(KEY, OWNER) == 0.0
        table.hold(KEY, TAKER)
        clock.now += 20
    table.end_takeover(KEY)
    assert table.remaining(KEY, OWNER if ended == "refused" else TAKER) == 10.0
