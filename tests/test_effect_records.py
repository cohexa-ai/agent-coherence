# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record on a registry: begin, settle and read.

A caller-owned key names one external effect. A begin records the intent
before the effect runs, a settle records the outcome the caller reconciled,
and a read returns the record. A begin on a recorded key is refused, never
admitted again: that refusal is what stops a blind second fire.

A settle stores the settler's identity and the evidence digest the caller
computed over its own proof; the library never receives the proof itself.
While a reconciler is named, only it may settle; with none named, the owner
settles.

Every test runs on the shared ``registry`` fixture, so both registries answer
the same scenarios.

The tests are in two groups:

- :class:`TestEffectRecordContract` uses the effect verbs alone: no raw SQL,
  no registry construction, no state log. Another backend's parity module can
  collect it by name and supply its own ``registry`` fixture.
- The module-level tests below it read each registry's own store, construct
  registries, or drive every other registry member, so they stay here.
"""

from __future__ import annotations

import hashlib
import inspect
import sys
import threading
import warnings
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import EffectRecordStore
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.basis import BASIS_MAX_MEMBERS, BasisMember, EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    EffectInputInvalid,
)
from ccs.core.states import MESIState
from ccs.core.types import (
    EFFECT_KEY_MAX_BYTES,
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_REJECTED,
    EFFECT_STATE_UNKNOWN,
    Artifact,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectRecord,
    EffectSettled,
    EffectSettleRefused,
)
from tests.test_registry_lock_coverage import _public_members, _synth_value

_KEY = "charge-order-17"
_DIGEST = hashlib.sha256(b"charge order 17: 12 EUR").hexdigest()
_OTHER_DIGEST = hashlib.sha256(b"charge order 17: 13 EUR").hexdigest()
_OWNER = UUID(int=42)
_OTHER_OWNER = UUID(int=43)
_RECONCILER = UUID(int=44)
_BASIS = (
    EffectBasisMember("orders/17.json", 3, owner_generation=2),
    EffectBasisMember("budget.md", 7, registration=str(UUID(int=7))),
)
_BEGUN_AT = 1_700_000_000.5
_SETTLED_AT = 1_700_000_004.25
# The digest the caller computed over its own proof; the proof never reaches
# the library.
_EVIDENCE_DIGEST = hashlib.sha256(b'{"receipt": "r-17", "amount": 12}').hexdigest()
_OTHER_EVIDENCE_DIGEST = hashlib.sha256(b'{"receipt": "r-18"}').hexdigest()

EFFECT_VERBS = frozenset({"effect_begin", "effect_settle", "get_effect_record"})

_RACE_ROUNDS = 25
_JOIN_TIMEOUT = 10.0


def _begin(
    registry: Any,
    key: object = _KEY,
    *,
    digest: object = _DIGEST,
    basis: object = _BASIS,
    owner: object = _OWNER,
) -> EffectBeginAdmitted | EffectBeginRefused:
    return registry.effect_begin(
        key, payload_digest=digest, basis_members=basis, owner=owner, begun_at=_BEGUN_AT
    )


def _settle(
    registry: Any,
    key: object = _KEY,
    *,
    settler: object = _OWNER,
    reconciler: object = None,
    settled_as: object = EFFECT_STATE_CONFIRMED,
    evidence_digest: object = _EVIDENCE_DIGEST,
) -> EffectSettled | EffectSettleRefused:
    return registry.effect_settle(
        key,
        settler=settler,
        settled_as=settled_as,
        evidence_digest=evidence_digest,
        settled_at=_SETTLED_AT,
        reconciler=reconciler,
    )


def _admitted(registry: Any, key: str = _KEY, **kwargs: Any) -> EffectRecord:
    outcome = _begin(registry, key, **kwargs)
    assert isinstance(outcome, EffectBeginAdmitted)
    return outcome.record


def _settled(registry: Any, settled_as: str, key: str = _KEY) -> EffectRecord:
    _admitted(registry, key)
    outcome = _settle(registry, key, settled_as=settled_as)
    assert isinstance(outcome, EffectSettled)
    return outcome.record


def _members(count: int) -> tuple[EffectBasisMember, ...]:
    return tuple(EffectBasisMember(f"inputs/{index}.md", index + 1) for index in range(count))


def _race_two_begins(
    registry: Any, key: str, digests: tuple[str, str]
) -> tuple[list[EffectBeginAdmitted | EffectBeginRefused], bool]:
    """Two begins on ``key`` from one barrier, by two owners. Returns both
    outcomes and whether the two calls were ever in flight together."""
    barrier = threading.Barrier(2, timeout=5)
    outcomes: list[Any] = [None, None]
    failures: list[BaseException] = []
    in_flight = {"n": 0}
    in_flight_lock = threading.Lock()
    overlapped = threading.Event()

    def attempt(slot: int) -> None:
        try:
            barrier.wait()
            with in_flight_lock:
                in_flight["n"] += 1
                if in_flight["n"] > 1:
                    overlapped.set()
            try:
                outcomes[slot] = _begin(registry, key, digest=digests[slot], owner=UUID(int=100 + slot))
            finally:
                with in_flight_lock:
                    in_flight["n"] -= 1
        except BaseException as exc:  # noqa: BLE001 -- re-raised on the main thread
            failures.append(exc)

    threads = [threading.Thread(target=attempt, args=(slot,), daemon=True) for slot in (0, 1)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=_JOIN_TIMEOUT)
        assert not thread.is_alive(), "a racing begin never returned"
    if failures:
        raise failures[0]
    return outcomes, overlapped.is_set()


# Inputs a begin refuses before anything is stored: (refused input, the
# arguments that carry it).
_BAD_BEGIN_INPUTS: list[tuple[str, dict[str, object]]] = [
    ("key", {"key": ""}),
    ("key", {"key": "k" * (EFFECT_KEY_MAX_BYTES + 1)}),
    ("key", {"key": "é" * (EFFECT_KEY_MAX_BYTES // 2) + "kk"}),
    ("key", {"key": "a\x00b"}),
    ("key", {"key": "\ud800"}),
    ("key", {"key": None}),
    ("payload_digest", {"digest": _DIGEST.upper()}),
    ("payload_digest", {"digest": _DIGEST[:-1]}),
    ("payload_digest", {"digest": _DIGEST + "0"}),
    ("payload_digest", {"digest": "g" * 64}),
    ("payload_digest", {"digest": None}),
    ("basis_members", {"basis": None}),
    ("basis_members", {"basis": []}),
    ("basis_members", {"basis": _members(BASIS_MAX_MEMBERS + 1)}),
    ("basis_members", {"basis": "x"}),
    ("basis_members", {"basis": (BasisMember("orders/17.json", 3),)}),
    ("basis_members", {"basis": (_BASIS[0], EffectBasisMember("orders/17.json", 4))}),
    (
        "basis_members",
        {
            "basis": (
                EffectBasisMember("a.md", 1, registration=str(UUID(int=9))),
                EffectBasisMember("b.md", 1, registration=str(UUID(int=9))),
            )
        },
    ),
    ("owner", {"owner": str(_OWNER)}),
    ("owner", {"owner": None}),
]
_BAD_BEGIN_IDS = [
    "key-empty", "key-one-past", "key-multibyte-one-past", "key-nul", "key-lone-surrogate",
    "key-none", "digest-uppercase", "digest-short", "digest-long", "digest-not-hex",
    "digest-none", "basis-none", "basis-empty", "basis-one-past", "basis-string",
    "basis-gate-member", "basis-duplicate-path", "basis-duplicate-registration",
    "owner-string", "owner-none",
]

# Inputs a settle refuses before anything is read or written.
_BAD_SETTLE_INPUTS: list[tuple[str, dict[str, object]]] = [
    ("key", {"key": "k" * (EFFECT_KEY_MAX_BYTES + 1)}),
    ("settler", {"settler": str(_OWNER)}),
    ("settler", {"settler": None}),
    ("reconciler", {"reconciler": str(_RECONCILER)}),
    ("settled_as", {"settled_as": EFFECT_STATE_UNKNOWN}),
    ("settled_as", {"settled_as": "not_attempted"}),
    ("settled_as", {"settled_as": "CONFIRMED"}),
    ("evidence_digest", {"evidence_digest": "g" * 64}),
    ("evidence_digest", {"evidence_digest": _EVIDENCE_DIGEST.encode()}),
]
_BAD_SETTLE_IDS = [
    "key-one-past", "settler-string", "settler-none", "reconciler-string",
    "settled-as-unknown", "settled-as-not-attempted", "settled-as-uppercase",
    "evidence-digest-not-hex", "evidence-digest-bytes",
]

# A settle with no evidence digest, for either outcome: a ``rejected`` settle
# needs its proof that the effect was not applied.
_MISSING_EVIDENCE_DIGESTS = [
    None,
    "",
    _EVIDENCE_DIGEST.upper(),
    _EVIDENCE_DIGEST[:-1],
    _EVIDENCE_DIGEST + "0",
]
_MISSING_EVIDENCE_DIGEST_IDS = ["none", "empty", "uppercase", "short", "long"]


class TestEffectRecordContract:
    """What every registry that keeps effect records answers, through the
    effect verbs alone."""

    # -- begin ---------------------------------------------------------------

    def test_a_fresh_key_is_admitted_and_recorded_unknown(self, registry) -> None:
        outcome = _begin(registry)

        assert isinstance(outcome, EffectBeginAdmitted)
        assert outcome.record == EffectRecord(
            key=_KEY,
            payload_digest=_DIGEST,
            state=EFFECT_STATE_UNKNOWN,
            owner=_OWNER,
            basis=_BASIS,
            begun_at=_BEGUN_AT,
        )
        assert registry.get_effect_record(_KEY) == outcome.record

    @pytest.mark.parametrize("digest", [_DIGEST, _OTHER_DIGEST], ids=["same-digest", "other-digest"])
    def test_a_begin_on_an_unknown_record_is_refused_outcome_unknown(self, registry, digest) -> None:
        """A retry after a timeout must not fire again, whether it carries the
        payload it sent or a payload it derived again: the first attempt may
        already have fired."""
        stored = _admitted(registry)

        outcome = _begin(registry, digest=digest, owner=_OTHER_OWNER)

        assert isinstance(outcome, EffectBeginRefused)
        assert not isinstance(outcome, EffectBeginAdmitted)
        assert outcome.reason == EFFECT_OUTCOME_UNKNOWN_REASON
        # The carried record is the stored one, so the caller sees the digest
        # the first attempt recorded, not the one it just sent.
        assert outcome.record == stored
        assert outcome.record.payload_digest == _DIGEST
        assert registry.get_effect_record(_KEY) == stored

    @pytest.mark.parametrize(
        ("settled_as", "reason"),
        [
            (EFFECT_STATE_CONFIRMED, EFFECT_ALREADY_CONFIRMED_REASON),
            (EFFECT_STATE_REJECTED, EFFECT_KEY_REJECTED_REASON),
        ],
    )
    def test_a_begin_with_the_same_digest_on_a_settled_record_is_refused(
        self, registry, settled_as, reason
    ) -> None:
        stored = _settled(registry, settled_as)

        outcome = _begin(registry)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == reason
        assert outcome.record == stored
        assert (outcome.record.settled_by, outcome.record.evidence_digest) == (_OWNER, _EVIDENCE_DIGEST)
        assert registry.get_effect_record(_KEY) == stored

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_a_begin_with_another_digest_on_a_settled_record_is_a_payload_mismatch(
        self, registry, settled_as
    ) -> None:
        stored = _settled(registry, settled_as)

        outcome = _begin(registry, digest=_OTHER_DIGEST)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_PAYLOAD_MISMATCH_REASON
        assert outcome.record == stored
        assert outcome.record.payload_digest == _DIGEST
        assert registry.get_effect_record(_KEY) == stored

    @pytest.mark.parametrize("same_digest", [True, False], ids=["same-digest", "other-digest"])
    def test_two_racing_begins_admit_exactly_one(self, registry, same_digest) -> None:
        digests = (_DIGEST, _DIGEST if same_digest else _OTHER_DIGEST)
        overlapped_any = False
        default_switch_interval = sys.getswitchinterval()
        sys.setswitchinterval(1e-6)
        try:
            for round_no in range(_RACE_ROUNDS):
                key = f"race-{round_no}"
                outcomes, overlapped = _race_two_begins(registry, key, digests)
                overlapped_any = overlapped_any or overlapped
                admitted = [o for o in outcomes if isinstance(o, EffectBeginAdmitted)]
                refused = [o for o in outcomes if isinstance(o, EffectBeginRefused)]
                assert len(admitted) == 1, f"round {round_no}: {len(admitted)} begins admitted"
                assert len(refused) == 1
                assert refused[0].reason == EFFECT_OUTCOME_UNKNOWN_REASON
                assert refused[0].record == admitted[0].record
                assert registry.get_effect_record(key) == admitted[0].record
        finally:
            sys.setswitchinterval(default_switch_interval)
        # Not an assertion: a constrained runner may serialize the threads, and
        # the outcome above is asserted either way.
        if not overlapped_any:
            warnings.warn(
                "no racing begin round observed both calls in flight together; the "
                "runner may have serialized the threads, so the race window was not "
                "stressed this run",
                RuntimeWarning,
                stacklevel=1,
            )

    # -- settle, with no reconciler named -----------------------------------

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_the_owner_settles_an_unknown_record_storing_itself_and_the_evidence_digest(
        self, registry, settled_as
    ) -> None:
        begun = _admitted(registry)

        outcome = _settle(registry, settled_as=settled_as)

        assert isinstance(outcome, EffectSettled)
        assert outcome.record.state == settled_as
        assert outcome.record.settled_at == _SETTLED_AT
        assert outcome.record.settled_by == _OWNER
        assert outcome.record.evidence_digest == _EVIDENCE_DIGEST
        assert (outcome.record.key, outcome.record.payload_digest, outcome.record.owner) == (
            begun.key,
            begun.payload_digest,
            begun.owner,
        )
        assert (outcome.record.basis, outcome.record.begun_at) == (begun.basis, begun.begun_at)
        assert outcome.record.key_sha256 == begun.key_sha256
        assert registry.get_effect_record(_KEY) == outcome.record

    def test_a_settle_of_an_absent_key_is_not_found_and_writes_nothing(self, registry) -> None:
        outcome = _settle(registry)

        assert isinstance(outcome, EffectSettleRefused)
        assert outcome.reason == EFFECT_NOT_FOUND_REASON
        assert outcome.record is None
        assert registry.get_effect_record(_KEY) is None

    def test_a_settle_by_another_settler_is_not_owner_and_writes_nothing(self, registry) -> None:
        stored = _admitted(registry)

        outcome = _settle(registry, settler=_OTHER_OWNER)

        assert isinstance(outcome, EffectSettleRefused)
        assert outcome.reason == EFFECT_NOT_OWNER_REASON
        assert outcome.record == stored
        assert registry.get_effect_record(_KEY) == stored

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_another_settler_on_a_settled_record_is_not_owner_before_already_settled(
        self, registry, settled_as
    ) -> None:
        stored = _settled(registry, settled_as)

        outcome = _settle(registry, settler=_OTHER_OWNER)

        assert isinstance(outcome, EffectSettleRefused)
        assert outcome.reason == EFFECT_NOT_OWNER_REASON
        assert outcome.record == stored
        assert registry.get_effect_record(_KEY) == stored

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_the_owners_retry_is_already_settled_with_the_stored_state_settler_and_digest(
        self, registry, settled_as
    ) -> None:
        stored = _settled(registry, settled_as)
        flipped = EFFECT_STATE_REJECTED if settled_as == EFFECT_STATE_CONFIRMED else EFFECT_STATE_CONFIRMED

        outcome = _settle(registry, settled_as=flipped, evidence_digest=_OTHER_EVIDENCE_DIGEST)

        assert isinstance(outcome, EffectSettleRefused)
        assert outcome.reason == EFFECT_ALREADY_SETTLED_REASON
        assert outcome.record == stored
        assert (outcome.record.state, outcome.record.settled_by, outcome.record.evidence_digest) == (
            settled_as,
            _OWNER,
            _EVIDENCE_DIGEST,
        )
        assert registry.get_effect_record(_KEY) == stored

    # -- settle, with a reconciler named -------------------------------------

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_a_named_reconciler_settles_a_key_another_identity_began(
        self, registry, settled_as
    ) -> None:
        begun = _admitted(registry)

        outcome = _settle(
            registry, settler=_RECONCILER, reconciler=_RECONCILER, settled_as=settled_as
        )

        assert isinstance(outcome, EffectSettled)
        assert outcome.record.state == settled_as
        assert (outcome.record.settled_by, outcome.record.evidence_digest) == (
            _RECONCILER,
            _EVIDENCE_DIGEST,
        )
        assert outcome.record.owner == begun.owner == _OWNER
        assert registry.get_effect_record(_KEY) == outcome.record

    @pytest.mark.parametrize("settler", [_OWNER, _OTHER_OWNER], ids=["owner", "other"])
    def test_while_a_reconciler_is_named_any_other_settler_is_reconciler_only(
        self, registry, settler
    ) -> None:
        """The owner included: while a reconciler is named, an agent session
        can no longer mark its own effect settled."""
        stored = _admitted(registry)

        outcome = _settle(registry, settler=settler, reconciler=_RECONCILER)

        assert isinstance(outcome, EffectSettleRefused)
        assert outcome.reason == EFFECT_RECONCILER_ONLY_REASON
        assert outcome.record == stored
        assert registry.get_effect_record(_KEY) == stored

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    def test_the_reconcilers_retry_is_already_settled_and_the_owner_reconciler_only(
        self, registry, settled_as
    ) -> None:
        _admitted(registry)
        _settle(registry, settler=_RECONCILER, reconciler=_RECONCILER, settled_as=settled_as)
        stored = registry.get_effect_record(_KEY)

        retry = _settle(registry, settler=_RECONCILER, reconciler=_RECONCILER)
        owner = _settle(registry, settler=_OWNER, reconciler=_RECONCILER)

        assert isinstance(retry, EffectSettleRefused)
        assert retry.reason == EFFECT_ALREADY_SETTLED_REASON
        assert retry.record == stored
        assert isinstance(owner, EffectSettleRefused)
        assert owner.reason == EFFECT_RECONCILER_ONLY_REASON
        assert registry.get_effect_record(_KEY) == stored

    # -- the evidence digest -------------------------------------------------

    @pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
    @pytest.mark.parametrize(
        "evidence_digest", _MISSING_EVIDENCE_DIGESTS, ids=_MISSING_EVIDENCE_DIGEST_IDS
    )
    def test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing(
        self, registry, evidence_digest, settled_as
    ) -> None:
        stored = _admitted(registry)

        with pytest.raises(EffectInputInvalid) as caught:
            _settle(registry, settled_as=settled_as, evidence_digest=evidence_digest)

        assert caught.value.input_name == "evidence_digest"
        assert registry.get_effect_record(_KEY) == stored

    # -- read ----------------------------------------------------------------

    def test_a_read_of_an_absent_key_is_none_and_a_later_begin_still_admits(self, registry) -> None:
        assert registry.get_effect_record(_KEY) is None

        assert isinstance(_begin(registry), EffectBeginAdmitted)

    # -- basis ---------------------------------------------------------------

    @pytest.mark.parametrize("count", [1, BASIS_MAX_MEMBERS])
    def test_a_basis_of_one_to_the_bound_is_admitted(self, registry, count) -> None:
        record = _admitted(registry, basis=_members(count))

        assert record.basis == _members(count)

    def test_the_basis_keeps_its_order_and_members_without_a_registration_coexist(
        self, registry
    ) -> None:
        basis = (
            EffectBasisMember("z.md", 4),
            EffectBasisMember("a.md", 9, owner_generation=0, name_kind="key"),
            EffectBasisMember("m.md", 2, registration=str(UUID(int=5))),
        )

        _admitted(registry, basis=list(basis))

        stored = registry.get_effect_record(_KEY)
        assert stored.basis == basis
        assert isinstance(stored.basis, tuple)

    def test_the_stored_basis_is_the_first_admissions(self, registry) -> None:
        _admitted(registry)

        outcome = _begin(registry, basis=_members(2))

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.record.basis == _BASIS
        assert registry.get_effect_record(_KEY).basis == _BASIS

    # -- input bounds --------------------------------------------------------

    @pytest.mark.parametrize(
        "key",
        ["k", "k" * EFFECT_KEY_MAX_BYTES, "é" * (EFFECT_KEY_MAX_BYTES // 2) + "k"],
        ids=["one-byte", "at-bound", "multibyte-at-bound"],
    )
    def test_a_key_within_its_bound_is_admitted(self, registry, key) -> None:
        assert _admitted(registry, key).key == key
        assert registry.get_effect_record(key).key == key

    @pytest.mark.parametrize("key", [_KEY, "billing/café/charge"], ids=["ascii", "non-ascii"])
    def test_every_record_carries_the_sha256_of_its_keys_utf8_bytes(self, registry, key) -> None:
        expected = hashlib.sha256(key.encode("utf-8")).hexdigest()

        assert _admitted(registry, key).key_sha256 == expected
        assert registry.get_effect_record(key).key_sha256 == expected

    @pytest.mark.parametrize(("refused", "arguments"), _BAD_BEGIN_INPUTS, ids=_BAD_BEGIN_IDS)
    def test_a_begin_outside_the_bounds_is_refused_typed(self, registry, refused, arguments) -> None:
        with pytest.raises(EffectInputInvalid) as caught:
            _begin(registry, **arguments)

        assert caught.value.input_name == refused
        if refused != "key":
            assert registry.get_effect_record(_KEY) is None

    @pytest.mark.parametrize(("refused", "arguments"), _BAD_SETTLE_INPUTS, ids=_BAD_SETTLE_IDS)
    def test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing(
        self, registry, refused, arguments
    ) -> None:
        stored = _admitted(registry)

        with pytest.raises(EffectInputInvalid) as caught:
            _settle(registry, **arguments)

        assert caught.value.input_name == refused
        assert registry.get_effect_record(_KEY) == stored


# ---------------------------------------------------------------------------
# Per-registry checks: each registry's own store, construction, and every
# other registry member.
# ---------------------------------------------------------------------------


def _effect_row_count(registry: Any) -> int:
    if isinstance(registry, ArtifactRegistry):
        return len(registry._effect_records)  # noqa: SLF001 -- the store under test
    return registry._conn.execute("SELECT COUNT(*) FROM effect_records").fetchone()[0]  # noqa: SLF001


def _stored_settle_fields(registry: Any, key: str) -> dict[str, object]:
    """What the store itself holds for ``key``: the settler, the evidence
    digest and the key digest, read past the verbs."""
    if isinstance(registry, ArtifactRegistry):
        stored = registry._effect_records[key]  # noqa: SLF001 -- the store under test
        return {
            "settled_by": stored.settled_by,
            "evidence_digest": stored.evidence_digest,
            "key_sha256": stored.key_sha256,
        }
    conn = registry._conn  # noqa: SLF001
    row = conn.execute(
        "SELECT settled_by, evidence_digest, key_sha256 FROM effect_records WHERE key = ?", (key,)
    ).fetchone()
    return {"settled_by": UUID(hex=row[0]), "evidence_digest": row[1], "key_sha256": row[2]}


def test_the_registry_is_an_effect_record_store_with_the_protocols_parameters(registry) -> None:
    assert isinstance(registry, EffectRecordStore)
    for name in sorted(EFFECT_VERBS):
        declared = inspect.signature(getattr(EffectRecordStore, name)).parameters.values()
        hosted = inspect.signature(getattr(type(registry), name)).parameters.values()
        assert [(p.name, p.kind, p.default) for p in hosted] == [
            (p.name, p.kind, p.default) for p in declared
        ], name


@pytest.mark.parametrize("reconciler", [None, _RECONCILER], ids=["owner", "reconciler"])
def test_the_store_holds_the_settler_the_evidence_digest_and_the_key_digest(
    registry, reconciler
) -> None:
    _admitted(registry)
    settler = reconciler or _OWNER

    _settle(registry, settler=settler, reconciler=reconciler)

    assert _stored_settle_fields(registry, _KEY) == {
        "settled_by": settler,
        "evidence_digest": _EVIDENCE_DIGEST,
        "key_sha256": hashlib.sha256(_KEY.encode("utf-8")).hexdigest(),
    }
    if isinstance(registry, SqliteArtifactRegistry):
        columns = {row[1] for row in registry._conn.execute("PRAGMA table_info(effect_records)")}  # noqa: SLF001
        assert {"settled_by", "evidence_digest", "key_sha256"} <= columns
        assert not {"evidence", "evidence_sha256"} & columns


def test_the_admission_says_whether_the_record_survives_a_restart(registry) -> None:
    outcome = _begin(registry)

    assert isinstance(outcome, EffectBeginAdmitted)
    assert outcome.durable is (not isinstance(registry, ArtifactRegistry))


def test_a_refused_begin_adds_no_row(registry) -> None:
    _admitted(registry)
    _begin(registry)
    _begin(registry, digest=_OTHER_DIGEST, owner=_OTHER_OWNER)
    for _refused, arguments in _BAD_BEGIN_INPUTS:
        with pytest.raises(EffectInputInvalid):
            _begin(registry, **{"key": "another-key", **arguments})

    assert _effect_row_count(registry) == 1


def test_a_begin_race_stores_one_row(registry) -> None:
    outcomes, _overlapped = _race_two_begins(registry, _KEY, (_DIGEST, _OTHER_DIGEST))

    assert sum(isinstance(o, EffectBeginAdmitted) for o in outcomes) == 1
    assert _effect_row_count(registry) == 1


def test_only_settle_can_produce_confirmed(registry) -> None:
    """No registry member but the settle changes an effect record. Every other
    public member is driven with the arguments the lock-coverage check
    synthesizes; every record, each state included, is unchanged afterwards and
    no record is added."""
    _admitted(registry, "begun")
    seeded = {
        "begun": registry.get_effect_record("begun"),
        "confirmed": _settled(registry, EFFECT_STATE_CONFIRMED, "confirmed"),
        "rejected": _settled(registry, EFFECT_STATE_REJECTED, "rejected"),
    }
    # ``close`` ends the connection the check reads through and writes no row.
    others = sorted(set(_public_members(type(registry))) - EFFECT_VERBS - {"close"})

    for name in others:
        member = inspect.getattr_static(type(registry), name)
        if isinstance(member, property):
            getattr(registry, name)
            continue
        method = getattr(registry, name)
        arguments = {
            p.name: _synth_value(p)
            for p in inspect.signature(method).parameters.values()
            if p.default is inspect.Parameter.empty
            and p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
        }
        try:
            method(**arguments)
        except Exception:  # noqa: BLE001 -- only what the call leaves behind is checked
            pass

    assert {key: registry.get_effect_record(key) for key in seeded} == seeded
    assert seeded["begun"].state == EFFECT_STATE_UNKNOWN
    assert _effect_row_count(registry) == len(seeded)


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_effect_verbs_write_no_state_log_entry_and_keep_the_sequence(
    backend: str, tmp_path: Path
) -> None:
    """Replay reads the state log; an effect record is no coherence state, so
    the effect verbs append nothing and reserve no sequence number."""
    emitted: list[dict[str, Any]] = []
    options: dict[str, Any] = {"state_log": emitted.append, "instance_id": "effect-records-test"}
    registry = (
        ArtifactRegistry(**options)
        if backend == "memory"
        else SqliteArtifactRegistry(tmp_path / "effect-log.db", **options)
    )
    try:
        artifact = Artifact(id=uuid4(), name="plan.md", version=1)
        registry.register_artifact(artifact, "v1")
        registry.set_agent_state(artifact.id, uuid4(), MESIState.SHARED, trigger="fetch", tick=1)
        entries_before, sequence_before = len(emitted), registry._seq  # noqa: SLF001
        assert sequence_before > 0

        _admitted(registry)
        _begin(registry)
        _settle(registry, settler=_OTHER_OWNER)
        _settle(registry, reconciler=_RECONCILER)
        _settle(registry)
        _settle(registry)
        registry.get_effect_record(_KEY)

        assert (len(emitted), registry._seq) == (entries_before, sequence_before)  # noqa: SLF001
    finally:
        if backend == "sqlite":
            registry.close()
