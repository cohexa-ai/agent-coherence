# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Leased effect keys on a registry: begin, renew, settle and take over.

The caller that begins a key with a lease holds it, and proves that by its
attempt id. While the lease runs, nobody else gets the key. Once it has ended,
another caller may take the key over: from then on the former holder can
neither renew nor settle it. A takeover runs nothing.

Every test runs on the shared ``registry`` fixture, so both registries answer
the same scenarios, and on a clock the test sets. What only a store on disk can
get wrong is in tests/coordinator/test_effect_lease_storage.py.
"""

from __future__ import annotations

import dataclasses
import hashlib
import os
import random
import re
import signal
import threading
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import EffectLeaseStore
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_ATTEMPT_REPLACED_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_LEASED_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_OWNER_LIVE_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    EFFECT_TAKEOVER_REQUIRED_REASON,
    EffectInputInvalid,
    EffectLeaseUnsupported,
)
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_REJECTED,
    EFFECT_STATE_UNKNOWN,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectLeaseNotConfirmed,
    EffectLeaseRenewed,
    EffectRenewRefused,
    EffectSettled,
    EffectSettleRefused,
    EffectTakenOver,
    EffectTakeoverRefused,
)
from tests.effect_basis_helpers import BasisInput, current_basis
from tests.effect_lease_helpers import (
    DIGEST,
    KEY,
    NOT_AN_ATTEMPT,
    OTHER,
    OWNER,
    RECONCILER,
    TAKER,
    TTL,
    Clock,
    begin_leased,
    begin_plain,
    leased,
    settle_attempt,
    settle_plain,
    taken_over,
    use_clock,
)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(registry: Any, clock: Clock) -> Any:
    return use_clock(registry, clock)


def test_the_registry_offers_leases_through_the_protocol(store) -> None:
    assert isinstance(store, EffectLeaseStore)
    assert store.offers_effect_leases is True


class TestBegin:
    def test_the_caller_gets_its_hold_and_the_record_of_a_plain_begin(self, store) -> None:
        answer = begin_leased(store)
        plain = begin_plain(store, "plain")

        assert isinstance(answer, EffectBeginAdmitted)
        assert re.fullmatch(r"[0-9a-f]{64}", answer.attempt.attempt_id)
        assert (answer.attempt.token, answer.attempt.lease_seconds) == (0, TTL)
        assert answer.durable == plain.durable
        assert plain.attempt is None
        assert store.get_effect_record(KEY) == answer.record
        assert (answer.record.owner, answer.record.state) == (OWNER, EFFECT_STATE_UNKNOWN)

    def test_every_hold_has_an_id_of_its_own_and_no_repr_shows_it(self, store) -> None:
        first, second = begin_leased(store, "one"), begin_leased(store, "two")
        assert first.attempt.attempt_id != second.attempt.attempt_id
        assert first.attempt.attempt_id not in repr(first)

    def test_a_refused_begin_is_the_plain_one_and_leaves_the_holder(self, store) -> None:
        attempt = leased(store)
        again = begin_leased(store, owner=TAKER, payload_digest=NOT_AN_ATTEMPT)

        assert again == EffectBeginRefused(EFFECT_OUTCOME_UNKNOWN_REASON, store.get_effect_record(KEY))
        assert again == begin_plain(store, owner=TAKER, payload_digest=NOT_AN_ATTEMPT)
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)

    @pytest.mark.parametrize(
        ("settled_as", "reason"),
        [
            (EFFECT_STATE_CONFIRMED, EFFECT_ALREADY_CONFIRMED_REASON),
            (EFFECT_STATE_REJECTED, EFFECT_KEY_REJECTED_REASON),
        ],
    )
    def test_a_settled_key_is_never_leased_again(self, store, settled_as, reason) -> None:
        settle_attempt(store, leased(store).attempt_id, settled_as=settled_as)
        assert begin_leased(store).reason == reason
        reworded = begin_leased(store, payload_digest=NOT_AN_ATTEMPT)
        assert reworded == begin_plain(store, payload_digest=NOT_AN_ATTEMPT)

    def test_a_leased_begin_does_not_lease_a_key_begun_without_one(self, store) -> None:
        begin_plain(store)
        assert isinstance(begin_leased(store), EffectBeginRefused)
        assert store.effect_takeover(KEY, taker=TAKER).reason == EFFECT_NOT_LEASED_REASON
        assert isinstance(settle_plain(store), EffectSettled)

    def test_a_stale_basis_leases_nothing(self, store) -> None:
        (member,) = current_basis(store, BasisInput("orders/18.json", 3))
        stale = dataclasses.replace(member, version=member.version + 1)
        assert isinstance(begin_leased(store, basis_members=(stale,)), EffectBeginRefused)
        assert store.get_effect_record(KEY) is None
        assert store.effect_takeover(KEY, taker=TAKER).reason == EFFECT_NOT_FOUND_REASON


class TestRenew:
    def test_a_renewal_gives_one_full_lease_from_now(self, store, clock) -> None:
        attempt = leased(store)
        for _ in range(3):
            clock.now += 20
            assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
        clock.now += 29
        assert store.effect_takeover(KEY, taker=TAKER).lease_remaining == 1.0

    def test_a_holder_whose_lease_ended_renews_while_nobody_took_the_key(self, store, clock) -> None:
        attempt = leased(store)
        clock.now += 300
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
        assert store.effect_takeover(KEY, taker=TAKER).reason == EFFECT_OWNER_LIVE_REASON

    def test_a_replaced_holder_is_told_so_and_does_not_extend_the_new_lease(self, store, clock) -> None:
        former = leased(store)
        clock.now += 31
        taken_over(store)
        clock.now += 20

        assert store.effect_renew(KEY, attempt_id=former.attempt_id) == EffectRenewRefused(
            EFFECT_ATTEMPT_REPLACED_REASON
        )
        assert store.effect_takeover(KEY, taker=OTHER).lease_remaining == 10.0

    def test_a_key_that_cannot_be_renewed_says_why(self, store) -> None:
        begin_plain(store, "plain")
        settle_attempt(store, (attempt := leased(store)).attempt_id)

        assert store.effect_renew("never", attempt_id=NOT_AN_ATTEMPT).reason == EFFECT_NOT_FOUND_REASON
        assert store.effect_renew("plain", attempt_id=NOT_AN_ATTEMPT).reason == EFFECT_NOT_LEASED_REASON
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id).reason == EFFECT_ALREADY_SETTLED_REASON

    def test_a_renewal_waits_for_no_other_verb(self, store) -> None:
        attempt = leased(store)
        entered, leave = threading.Event(), threading.Event()

        def hold_the_registry() -> None:
            with store.abort_guard():
                entered.set()
                leave.wait(10)

        holder = threading.Thread(target=hold_the_registry)
        holder.start()
        answers: list[Any] = []
        renewal = threading.Thread(
            target=lambda: answers.append(store.effect_renew(KEY, attempt_id=attempt.attempt_id))
        )
        try:
            assert entered.wait(10)
            renewal.start()
            renewal.join(5)
            assert answers == [EffectLeaseRenewed(TTL)]
        finally:
            leave.set()
            holder.join(10)
            renewal.join(10)


class TestSettle:
    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_the_attempt_id_settles_the_key_under_any_identity(self, store, settled_as) -> None:
        attempt = leased(store)
        answer = settle_attempt(store, attempt.attempt_id, settler=OTHER, settled_as=settled_as)

        assert isinstance(answer, EffectSettled)
        assert store.get_effect_record(KEY) == answer.record
        assert (answer.record.owner, answer.record.settled_by) == (OWNER, OTHER)

    def test_a_holder_whose_lease_ended_settles_while_nobody_took_the_key(self, store, clock) -> None:
        attempt = leased(store)
        clock.now += 300
        assert isinstance(settle_attempt(store, attempt.attempt_id), EffectSettled)

    def test_a_replaced_holder_never_settles(self, store, clock) -> None:
        former = leased(store)
        clock.now += 31
        attempt = taken_over(store)
        stored = store.get_effect_record(KEY)

        assert settle_attempt(store, former.attempt_id) == EffectSettleRefused(
            EFFECT_ATTEMPT_REPLACED_REASON, stored
        )
        assert store.get_effect_record(KEY) == stored
        assert isinstance(settle_attempt(store, attempt.attempt_id, settler=TAKER), EffectSettled)

    def test_a_settled_record_never_changes_again(self, store) -> None:
        attempt = leased(store)
        settle_attempt(store, attempt.attempt_id)
        stored = store.get_effect_record(KEY)

        for refused in (
            settle_attempt(store, attempt.attempt_id, settled_as=EFFECT_STATE_REJECTED),
            settle_attempt(store, None, settled_as=EFFECT_STATE_REJECTED),
            settle_plain(store, settled_as=EFFECT_STATE_REJECTED),
        ):
            assert refused == EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON, stored)
        assert store.get_effect_record(KEY) == stored

    def test_without_an_attempt_id_the_answer_says_whether_the_owner_may_still_run(
        self, store, clock
    ) -> None:
        leased(store)
        stored = store.get_effect_record(KEY)
        clock.now += 10
        assert settle_attempt(store, None) == EffectSettleRefused(
            EFFECT_OWNER_LIVE_REASON, stored, lease_remaining=20.0
        )
        clock.now += 20
        assert settle_attempt(store, None) == EffectSettleRefused(EFFECT_TAKEOVER_REQUIRED_REASON, stored)
        assert store.get_effect_record(KEY) == stored

    @pytest.mark.parametrize("elapsed", [0, 31])
    def test_the_plain_settle_never_settles_a_leased_key(self, store, clock, elapsed) -> None:
        """Not even for the identity that began it, and not after the lease ended."""
        leased(store)
        stored = store.get_effect_record(KEY)
        clock.now += elapsed

        assert settle_plain(store) == EffectSettleRefused(EFFECT_NOT_OWNER_REASON, stored)
        assert settle_plain(store, settler=RECONCILER, reconciler=RECONCILER) == EffectSettleRefused(
            EFFECT_NOT_OWNER_REASON, stored
        )
        assert settle_plain(store, reconciler=RECONCILER) == EffectSettleRefused(
            EFFECT_RECONCILER_ONLY_REASON, stored
        )
        assert store.get_effect_record(KEY) == stored

    def test_a_key_without_a_lease_settles_as_the_plain_verb_settles_it(self, store) -> None:
        begin_plain(store)
        stored = store.get_effect_record(KEY)
        assert settle_attempt(store, NOT_AN_ATTEMPT) == EffectSettleRefused(EFFECT_NOT_LEASED_REASON, stored)
        assert settle_attempt(store, None, settler=OTHER) == EffectSettleRefused(
            EFFECT_NOT_OWNER_REASON, stored
        )
        assert isinstance(settle_attempt(store, None), EffectSettled)

    def test_while_a_reconciler_is_named_the_attempt_id_is_not_enough(self, store) -> None:
        attempt = leased(store)
        refused = settle_attempt(store, attempt.attempt_id, reconciler=RECONCILER)
        assert refused.reason == EFFECT_RECONCILER_ONLY_REASON
        settled = settle_attempt(store, attempt.attempt_id, settler=RECONCILER, reconciler=RECONCILER)
        assert isinstance(settled, EffectSettled)

    def test_a_key_never_begun_is_not_found(self, store) -> None:
        assert settle_attempt(store, NOT_AN_ATTEMPT) == EffectSettleRefused(EFFECT_NOT_FOUND_REASON)
        assert settle_attempt(store, None) == EffectSettleRefused(EFFECT_NOT_FOUND_REASON)


class TestTakeover:
    def test_a_live_lease_is_refused_and_asking_does_not_extend_it(self, store, clock) -> None:
        leased(store)
        stored = store.get_effect_record(KEY)
        for left in (20.0, 10.0, 0.5):
            clock.now = 1000.0 + TTL - left
            assert store.effect_takeover(KEY, taker=TAKER) == EffectTakeoverRefused(
                EFFECT_OWNER_LIVE_REASON, stored, lease_remaining=left
            )
        clock.now = 1000.0 + TTL
        assert isinstance(store.effect_takeover(KEY, taker=TAKER), EffectTakenOver)

    def test_the_taker_gets_a_fresh_hold_of_the_same_length(self, store, clock) -> None:
        former = leased(store, lease_seconds=60)
        stored = store.get_effect_record(KEY)
        clock.now += 60

        answer = store.effect_takeover(KEY, taker=TAKER)
        assert answer.record == stored == store.get_effect_record(KEY), "a takeover changes no recorded fact"
        assert (answer.attempt.token, answer.attempt.lease_seconds) == (1, 60.0)
        assert answer.attempt.attempt_id != former.attempt_id
        assert answer.attempt.attempt_id not in repr(answer)

    def test_the_token_counts_every_takeover(self, store, clock) -> None:
        tokens = [leased(store).token]
        for taker in (TAKER, OTHER, TAKER, OWNER):
            clock.now += 31
            tokens.append(taken_over(store, taker=taker).token)
        assert tokens == [0, 1, 2, 3, 4]

    def test_the_new_hold_has_a_full_lease(self, store, clock) -> None:
        leased(store)
        clock.now += 300
        attempt = taken_over(store)
        assert store.effect_takeover(KEY, taker=OTHER).lease_remaining == TTL
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)

    def test_only_the_named_reconciler_takes_a_key_over(self, store, clock) -> None:
        leased(store)
        clock.now += 31
        refused = store.effect_takeover(KEY, taker=TAKER, reconciler=RECONCILER)
        assert refused.reason == EFFECT_RECONCILER_ONLY_REASON
        assert isinstance(
            store.effect_takeover(KEY, taker=RECONCILER, reconciler=RECONCILER), EffectTakenOver
        )

    @pytest.mark.parametrize("refusal", ["reconciler", "live", "input"])
    def test_a_refused_takeover_leaves_the_lease_as_it_was(self, store, clock, refusal) -> None:
        """Else callers that keep asking would keep a dead holder's lease alive."""
        leased(store)
        clock.now += 25
        if refusal == "reconciler":
            assert store.effect_takeover(KEY, taker=TAKER, reconciler=RECONCILER).record is not None
        elif refusal == "live":
            assert store.effect_takeover(KEY, taker=TAKER).lease_remaining == 5.0
        else:
            with pytest.raises(EffectInputInvalid):
                store.effect_takeover(KEY, taker="taker")
        clock.now += 5
        assert isinstance(store.effect_takeover(KEY, taker=TAKER), EffectTakenOver)

    @pytest.mark.parametrize("moment", ["marked", "stored"])
    def test_an_interrupted_takeover_leaves_the_key_to_whoever_holds_it(
        self, store, clock, monkeypatch, moment
    ) -> None:
        attempt = leased(store)
        clock.now += 31
        leases = store._effect_leases  # noqa: SLF001
        mark = leases.start_takeover

        def interrupted(*asked: Any) -> None:
            if moment == "marked":
                assert mark(*asked) == 0.0
            raise KeyboardInterrupt

        with monkeypatch.context() as patched:
            patched.setattr(leases, "start_takeover" if moment == "marked" else "hold", interrupted)
            with pytest.raises(KeyboardInterrupt):
                store.effect_takeover(KEY, taker=TAKER)
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == (
            EffectLeaseRenewed(TTL) if moment == "marked" else EffectRenewRefused(EFFECT_ATTEMPT_REPLACED_REASON)
        )
        assert store.effect_takeover(KEY, taker=OTHER).lease_remaining == TTL
        clock.now += 31
        assert taken_over(store, taker=OTHER).token == (1 if moment == "marked" else 2)

    def test_a_key_that_cannot_be_taken_says_why(self, store) -> None:
        begin_plain(store)
        stored = store.get_effect_record(KEY)
        assert store.effect_takeover("never", taker=TAKER) == EffectTakeoverRefused(EFFECT_NOT_FOUND_REASON)
        assert store.effect_takeover(KEY, taker=TAKER) == EffectTakeoverRefused(
            EFFECT_NOT_LEASED_REASON, stored
        )

    def test_of_racing_takers_one_gets_the_key(self, store, clock) -> None:
        for round_ in range(10):
            key = f"raced-{round_}"
            leased(store, key)
            clock.now += 31
            start = threading.Barrier(4, timeout=10)
            answers: list[Any] = []

            def take(number: int, key: str = key, start: Any = start, answers: Any = answers) -> None:
                start.wait()
                answers.append(store.effect_takeover(key, taker=UUID(int=100 + number)))

            takers = [threading.Thread(target=take, args=(number,)) for number in range(4)]
            for thread in takers:
                thread.start()
            for thread in takers:
                thread.join(10)
            assert sorted(isinstance(answer, EffectTakenOver) for answer in answers) == [False, False, False, True]


class TestServing:
    def test_every_unsettled_key_has_a_full_lease_from_the_start(self, store, clock) -> None:
        leased(store, "one")
        settled = leased(store, "settled")
        settle_attempt(store, settled.attempt_id, "settled")
        clock.now += 300
        store.serve_effect_leases()

        renewed = store.effect_renew("settled", attempt_id=settled.attempt_id)
        assert renewed == EffectRenewRefused(EFFECT_ALREADY_SETTLED_REASON), "a settled key has no lease"
        assert store.effect_takeover("one", taker=TAKER).lease_remaining == TTL
        assert store.effect_takeover("settled", taker=TAKER).reason == EFFECT_ALREADY_SETTLED_REASON
        clock.now += 30
        assert isinstance(store.effect_takeover("one", taker=TAKER), EffectTakenOver)

    @pytest.mark.parametrize("first", ["settle", "takeover", "renew"])
    def test_without_a_server_the_first_verb_starts_the_leases(self, store, clock, first) -> None:
        """A store used directly has nobody to say that callers can reach it."""
        attempt = leased(store)
        use_clock(store, clock)  # as after a restart: no lease runs yet
        answer = {
            "settle": lambda: settle_attempt(store, None),
            "takeover": lambda: store.effect_takeover(KEY, taker=TAKER),
            "renew": lambda: store.effect_renew(KEY, attempt_id=attempt.attempt_id),
        }[first]()
        if first == "renew":
            assert answer == EffectLeaseRenewed(TTL)
        else:
            assert (answer.reason, answer.lease_remaining) == (EFFECT_OWNER_LIVE_REASON, TTL)
        clock.now += 30
        assert isinstance(store.effect_takeover(KEY, taker=TAKER), EffectTakenOver)


class TestInputs:
    @pytest.mark.parametrize(
        "seconds", [14.999, 0, -1, 3600.001, float("nan"), float("inf"), True, "30", None]
    )
    def test_a_lease_length_outside_the_bounds_begins_nothing(self, store, seconds) -> None:
        with pytest.raises(EffectInputInvalid):
            begin_leased(store, lease_seconds=seconds)
        assert store.get_effect_record(KEY) is None

    @pytest.mark.parametrize("seconds", [15, 3600])
    def test_both_bounds_are_lease_lengths(self, store, seconds) -> None:
        assert leased(store, lease_seconds=seconds).lease_seconds == float(seconds)

    @pytest.mark.parametrize("attempt_id", ["", "A" * 64, "a" * 63, "a" * 65, 7, b"a" * 64])
    def test_an_attempt_id_of_another_form_is_refused_and_not_repeated(self, store, attempt_id) -> None:
        leased(store)
        stored = store.get_effect_record(KEY)
        for call in (
            lambda: settle_attempt(store, attempt_id),
            lambda: store.effect_renew(KEY, attempt_id=attempt_id),
        ):
            with pytest.raises(EffectInputInvalid) as error:
                call()
            assert not attempt_id or str(attempt_id) not in str(error.value).replace("64", "")
        assert store.get_effect_record(KEY) == stored

    @pytest.mark.parametrize("key", ["", "k" * 256, 7])
    def test_every_verb_refuses_a_key_no_record_can_have(self, store, key) -> None:
        for call in (
            lambda: begin_leased(store, key),
            lambda: settle_attempt(store, NOT_AN_ATTEMPT, key),
            lambda: store.effect_takeover(key, taker=TAKER),
            lambda: store.effect_renew(key, attempt_id=NOT_AN_ATTEMPT),
        ):
            with pytest.raises(EffectInputInvalid):
                call()


def _one_step(rng: random.Random) -> tuple[str, dict[str, Any]]:
    verb = rng.choice(["begin", "plain", "renew", "renew", "settle", "settle_plain", "take", "take", "wait", "serve"])
    identity = rng.choice([OWNER, TAKER, RECONCILER])
    return verb, {
        "key": rng.choice(["a", "b"]),
        "identity": identity,
        "reconciler": rng.choice([None, None, RECONCILER]),
        "holds": rng.randrange(6),
        "wait": rng.choice([1.0, 14.0, 15.0, 31.0]),
        "settled_as": rng.choice([EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED]),
    }


def _apply(store: Any, clock: Clock, held: list[str], verb: str, step: dict[str, Any]) -> Any:
    key, identity, reconciler = step["key"], step["identity"], step["reconciler"]
    attempt_id = held[step["holds"]] if step["holds"] < len(held) else None
    if verb == "wait":
        clock.now += step["wait"]
        return None
    if verb == "serve":
        return store.serve_effect_leases()
    if verb == "begin":
        answer = begin_leased(store, key, owner=identity, lease_seconds=15)
    elif verb == "plain":
        answer = begin_plain(store, key, owner=identity)
    elif verb == "renew":
        return store.effect_renew(key, attempt_id=attempt_id or NOT_AN_ATTEMPT)
    elif verb == "take":
        answer = store.effect_takeover(key, taker=identity, reconciler=reconciler)
    else:
        settle = settle_plain if verb == "settle_plain" else settle_attempt
        first = () if verb == "settle_plain" else (attempt_id,)
        return settle(
            store, *first, key=key, settler=identity, reconciler=reconciler, settled_as=step["settled_as"]
        )
    if getattr(answer, "attempt", None) is not None:
        held.append(answer.attempt.attempt_id)
    return answer


def _comparable(answer: Any) -> str:
    """An answer without what may differ: the minted ids are out of ``repr``,
    and only a file outlives its process."""
    return re.sub(r"durable=(True|False)|(registration|artifact_id)=UUID\('[^']*'\)", "", repr(answer))


def test_both_registries_answer_every_sequence_alike(tmp_path: Path) -> None:
    """Random sequences of the verbs, the same on both, each step compared."""
    seen: set[str] = set()
    for seed in range(40):
        rng = random.Random(seed)
        clocks = Clock(), Clock()
        with SqliteArtifactRegistry(tmp_path / f"{seed}.db") as on_disk:
            stores = use_clock(ArtifactRegistry(), clocks[0]), use_clock(on_disk, clocks[1])
            held: tuple[list[str], list[str]] = ([], [])
            for number in range(40):
                verb, step = _one_step(rng)
                answers = [
                    _comparable(_apply(store, clock, ids, verb, step))
                    for store, clock, ids in zip(stores, clocks, held, strict=True)
                ]
                assert answers[0] == answers[1], (seed, number, verb, step)
                seen.add(answers[0].partition("(")[0])
                seen.update(re.findall(r"reason='(\w+)'", answers[0]))
    assert {
        "EffectBeginAdmitted",
        "EffectTakenOver",
        "EffectSettled",
        "EffectLeaseRenewed",
        EFFECT_OWNER_LIVE_REASON,
        EFFECT_TAKEOVER_REQUIRED_REASON,
        EFFECT_ATTEMPT_REPLACED_REASON,
        EFFECT_NOT_LEASED_REASON,
        EFFECT_ALREADY_SETTLED_REASON,
        EFFECT_RECONCILER_ONLY_REASON,
        EFFECT_NOT_OWNER_REASON,
    } <= seen, "the sequences did not reach every answer they compare"


def test_the_stored_digest_of_the_attempt_id_is_not_the_attempt_id(store) -> None:
    """What a reader of the store can see settles no key."""
    attempt = leased(store)
    stored = hashlib.sha256(attempt.attempt_id.encode()).hexdigest()
    assert settle_attempt(store, stored).reason == EFFECT_ATTEMPT_REPLACED_REASON


def test_an_interrupted_settle_leaves_no_settled_key_that_renews(store, monkeypatch) -> None:
    attempt = leased(store)

    def interrupted(_key: str) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(store._effect_leases, "drop", interrupted)  # noqa: SLF001
        with pytest.raises(KeyboardInterrupt):
            settle_attempt(store, attempt.attempt_id)
    assert store.get_effect_record(KEY).state == EFFECT_STATE_UNKNOWN
    assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)


def test_a_begin_that_cannot_make_an_attempt_id_records_nothing(store, monkeypatch) -> None:
    """Else the key would be recorded without the lease its caller asked for."""

    def no_entropy(_size: int) -> str:
        raise OSError("no entropy")

    with monkeypatch.context() as patched:
        patched.setattr("ccs.coordinator.effect_leases.secrets.token_hex", no_entropy)
        with pytest.raises(OSError, match="no entropy"):
            begin_leased(store)
    assert store.get_effect_record(KEY) is None


@pytest.mark.parametrize("moment", ["admitted", "stored"])
def test_an_interrupted_begin_leaves_no_key_without_its_lease(store, monkeypatch, moment) -> None:
    """Interrupted while its answer is made, or right after the record is stored."""
    begin = store._begin_effect  # noqa: SLF001

    def interrupted(*args: Any, **kwargs: Any) -> None:
        if moment == "stored":
            begin(*args, **kwargs)
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        if moment == "stored":
            patched.setattr(store, "_begin_effect", interrupted)
        else:
            patched.setattr(f"{type(store).__module__}.EffectBeginAdmitted", interrupted)
        with pytest.raises(KeyboardInterrupt):
            begin_leased(store)
    refused = store.effect_takeover(KEY, taker=TAKER)
    assert refused.reason in (EFFECT_NOT_FOUND_REASON, EFFECT_OWNER_LIVE_REASON)


@contextmanager
def _held_by_another_thread(*locks: Any) -> Iterator[None]:
    held, release = threading.Event(), threading.Event()

    def hold() -> None:
        with ExitStack() as stack:
            for lock in locks:
                stack.enter_context(lock)
            held.set()
            release.wait(60)

    thread = threading.Thread(target=hold)
    thread.start()
    try:
        assert held.wait(20)
        yield
    finally:
        release.set()
        thread.join(20)


def _in_a_forked_child(ask: Callable[[], bool]) -> bool:
    """Whether ``ask`` answers True in a forked child, within 20 seconds."""
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            signal.alarm(20)
            status = 0 if ask() else 1
        finally:
            os._exit(status)
    return os.waitpid(pid, 0)[1] == 0


@pytest.fixture(params=["memory", "sqlite", "sqlite-in-memory"])
def forked(request: pytest.FixtureRequest, tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Each kind of store, before a fork."""
    monkeypatch.chdir(tmp_path)
    if request.param == "memory":
        yield use_clock(ArtifactRegistry(), clock)
        return
    with SqliteArtifactRegistry(tmp_path / "f.db" if request.param == "sqlite" else ":memory:") as registry:
        yield use_clock(registry, clock)


@pytest.mark.filterwarnings("ignore::DeprecationWarning")  # fork() beside xdist's threads
class TestForkedChild:
    """The process it came from does not see what a child's copy of the leases
    grants, and hands the key on, so a child leases nothing."""

    def test_it_confirms_no_renewal(self, forked) -> None:
        """Nor waits for a lock another thread held at the fork."""
        attempt = leased(forked)
        with _held_by_another_thread(forked._lock, forked._effect_leases._lock):  # noqa: SLF001
            assert _in_a_forked_child(
                lambda: forked.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseNotConfirmed()
            )
        assert forked.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)

    @pytest.mark.parametrize("verb", ["begin", "settle", "takeover"])
    def test_it_begins_settles_and_takes_over_nothing(self, forked, clock, verb) -> None:
        attempt = leased(forked)
        basis = forked.get_effect_record(KEY).basis
        clock.now += 31
        call = {
            "begin": lambda: forked.effect_begin_leased(
                "next", payload_digest=DIGEST, basis_members=basis, owner=OWNER, begun_at=1.0, lease_seconds=TTL
            ),
            "settle": lambda: settle_attempt(forked, attempt.attempt_id),
            "takeover": lambda: forked.effect_takeover(KEY, taker=TAKER),
        }[verb]

        def refused() -> bool:
            forked.serve_effect_leases()
            try:
                call()
            except EffectLeaseUnsupported:
                return forked.offers_effect_leases is False
            return False

        with _held_by_another_thread(forked._lock, forked._effect_leases._lock):  # noqa: SLF001
            assert _in_a_forked_child(refused)
        assert forked.offers_effect_leases is True
