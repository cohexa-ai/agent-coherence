# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record on a registry: begin, settle and read.

A caller-owned key names one external effect. A begin records the intent
before the effect runs, a settle records the outcome the caller reconciled,
and a read returns the record. A begin on a recorded key is refused, never
admitted again: that refusal is what stops a blind second fire.

A begin on a fresh key compares every basis member with the store in its
admission step: a member whose version, registration or carried owner
generation moved, or whose path has no record, refuses the begin
``effect_basis_stale`` with every stale member, and nothing is stored. A
recorded key answers by its record first, whatever the basis. A member
without a registration is found by its path alone: an input deleted and
registered again at the same path and version is not stale to it, the limit
the guide states.

Every input, the timestamps and the read's key included, is checked before
anything is stored or read, and a refusal never repeats the value.

A settle stores the settler's identity and the evidence digest the caller
computed over its own proof; the library never receives the proof itself.
While a reconciler is named, only it may settle; with none named, the owner
settles.

Every test runs on the shared ``registry`` fixture, so both registries answer
the same scenarios.

The tests are in two groups:

- :class:`TestEffectRecordContract` uses the effect verbs, and the
  ``RegistryBase`` members that register and move the inputs a basis reads:
  no raw SQL, no registry construction, no state log. Another backend's
  parity module can collect it by name and supply its own ``registry``
  fixture.
- The module-level tests below it read each registry's own store, construct
  registries, or drive every other registry member, so they stay here.
"""

from __future__ import annotations

import hashlib
import inspect
import math
import sys
import threading
import warnings
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import (
    EffectRecordStore,
    effect_basis_digest,
    effect_basis_text,
)
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.basis import BASIS_MAX_MEMBERS, BasisMember, EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_BASIS_STALE_REASON,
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
from tests.effect_basis_helpers import BasisInput, current_basis, register_input
from tests.test_registry_lock_coverage import _public_members, _synth_value, _TrackingRLock

_KEY = "charge-order-17"
_DIGEST = hashlib.sha256(b"charge order 17: 12 EUR").hexdigest()
_OTHER_DIGEST = hashlib.sha256(b"charge order 17: 13 EUR").hexdigest()
_OWNER = UUID(int=42)
_OTHER_OWNER = UUID(int=43)
_RECONCILER = UUID(int=44)
# The inputs the decision reads: one member carries the owner generation it
# read, the other the registration. A begin reads them back from the registry
# it runs on (``_basis``), so they are current unless a test moves one.
_INPUTS = (
    BasisInput("orders/17.json", 3, with_generation=True),
    BasisInput("budget.md", 7, with_registration=True),
)
# A member refused before any lookup, where no registry is at hand.
_UNCHECKED_MEMBER = EffectBasisMember("orders/17.json", 3, owner_generation=2)
# The default basis of ``_begin``: the inputs as the registry holds them now.
_CURRENT: Any = object()
_BEGUN_AT = 1_700_000_000.5
_SETTLED_AT = 1_700_000_004.25
# The digest the caller computed over its own proof; the proof never reaches
# the library.
_EVIDENCE_DIGEST = hashlib.sha256(b'{"receipt": "r-17", "amount": 12}').hexdigest()
_OTHER_EVIDENCE_DIGEST = hashlib.sha256(b'{"receipt": "r-18"}').hexdigest()

EFFECT_VERBS = frozenset({"effect_begin", "effect_settle", "get_effect_record"})
# Tested in tests/test_effect_leases.py.
_LEASE_VERBS = frozenset({"effect_begin_leased", "effect_settle_attempt"})

_RACE_ROUNDS = 25
_JOIN_TIMEOUT = 10.0


def _basis(registry: Any) -> tuple[EffectBasisMember, ...]:
    """The inputs, registered when they have no record yet, as the registry
    holds them now."""
    return current_basis(registry, *_INPUTS)


def _begin(
    registry: Any,
    key: object = _KEY,
    *,
    digest: object = _DIGEST,
    basis: object = _CURRENT,
    owner: object = _OWNER,
    begun_at: object = _BEGUN_AT,
) -> EffectBeginAdmitted | EffectBeginRefused:
    basis_members = _basis(registry) if basis is _CURRENT else basis
    return registry.effect_begin(
        key, payload_digest=digest, basis_members=basis_members, owner=owner, begun_at=begun_at
    )


def _settle(
    registry: Any,
    key: object = _KEY,
    *,
    settler: object = _OWNER,
    reconciler: object = None,
    settled_as: object = EFFECT_STATE_CONFIRMED,
    evidence_digest: object = _EVIDENCE_DIGEST,
    settled_at: object = _SETTLED_AT,
) -> EffectSettled | EffectSettleRefused:
    return registry.effect_settle(
        key,
        settler=settler,
        settled_as=settled_as,
        evidence_digest=evidence_digest,
        settled_at=settled_at,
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


def _member_inputs(count: int) -> tuple[BasisInput, ...]:
    return tuple(BasisInput(f"inputs/{index}.md", index + 1) for index in range(count))


def _unchecked_members(count: int) -> tuple[EffectBasisMember, ...]:
    """Members for a basis refused before any lookup."""
    return tuple(EffectBasisMember(f"inputs/{index}.md", index + 1) for index in range(count))


def _row(registry: Any, path: str) -> Any:
    (row,) = registry.basis_rows((), (path,))
    return row


def _move_version(registry: Any, path: str) -> None:
    """A peer writer that holds no grant commits a new version of ``path``."""
    row = _row(registry, path)
    won = registry.commit_cas(
        row.artifact_id, uuid4(), expected_version=row.version, content_hash=f"peer-{row.version}", tick=2
    )
    assert isinstance(won, tuple), f"precondition: the peer's commit must win, got {won!r}"


def _move_owner_generation(registry: Any, path: str) -> None:
    """A write grant on ``path`` is taken and reclaimed: the owner generation
    moves and the version does not."""
    row = _row(registry, path)
    generation = registry.get_owner_generation(row.artifact_id)
    holder = uuid4()
    registry.set_agent_state(row.artifact_id, holder, MESIState.EXCLUSIVE, trigger="write", tick=1)
    registry.set_agent_state(row.artifact_id, holder, MESIState.INVALID, trigger="reclaim_heartbeat", tick=2)
    assert registry.get_owner_generation(row.artifact_id) != generation, (
        "precondition: the owner generation must move"
    )
    assert _row(registry, path).version == row.version, "precondition: the version must not move"


def _register_again(registry: Any, path: str) -> None:
    """``path`` is deleted and registered again at the version it had: a new
    record under the old name, with a new registration."""
    row = _row(registry, path)
    registry.remove_artifact(row.artifact_id)
    registry.register_artifact(
        Artifact(id=uuid4(), name=path, version=row.version, content_hash=f"h-{path}"), content=""
    )


def _race_two_begins(
    registry: Any, key: str, digests: tuple[str, str]
) -> tuple[list[EffectBeginAdmitted | EffectBeginRefused], bool]:
    """Two begins on ``key`` from one barrier, by two owners. Returns both
    outcomes and whether the two calls were ever in flight together."""
    basis = _basis(registry)  # read before the threads: registering is not what races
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
                outcomes[slot] = _begin(
                    registry, key, digest=digests[slot], basis=basis, owner=UUID(int=100 + slot)
                )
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


# Timestamps a begin and a settle refuse: (id, value). A bool is an int to
# Python; SQLite binds NaN as NULL, cannot bind an int past signed 64 bits and
# reads one past 2**53 back rounded.
_BAD_TIMESTAMPS: list[tuple[str, object]] = [
    ("none", None),
    ("nan", math.nan),
    ("plus-inf", math.inf),
    ("minus-inf", -math.inf),
    ("bool", True),
    ("string", "1"),
    ("int-past-2-53", 2**53 + 1),
]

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
    ("basis_members", {"basis": _unchecked_members(BASIS_MAX_MEMBERS + 1)}),
    ("basis_members", {"basis": "x"}),
    ("basis_members", {"basis": (BasisMember("orders/17.json", 3),)}),
    ("basis_members", {"basis": (_UNCHECKED_MEMBER, EffectBasisMember("orders/17.json", 4))}),
    # A path ``os.fsdecode`` gives a non-UTF-8 file name: SQLite cannot bind it.
    ("basis_members", {"basis": (_UNCHECKED_MEMBER, EffectBasisMember("orders/\udcff.json", 3))}),
    ("basis_members", {"basis": (EffectBasisMember("orders/17\x00.json", 3),)}),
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
    *[("begun_at", {"begun_at": value}) for _name, value in _BAD_TIMESTAMPS],
]
_BAD_BEGIN_IDS = [
    "key-empty", "key-one-past", "key-multibyte-one-past", "key-nul", "key-lone-surrogate",
    "key-none", "digest-uppercase", "digest-short", "digest-long", "digest-not-hex",
    "digest-none", "basis-none", "basis-empty", "basis-one-past", "basis-string",
    "basis-gate-member", "basis-duplicate-path", "basis-path-lone-surrogate", "basis-path-nul",
    "basis-duplicate-registration", "owner-string", "owner-none",
    *[f"begun-at-{name}" for name, _value in _BAD_TIMESTAMPS],
]

# Keys every verb refuses, the read included: (id, key).
_BAD_KEYS: list[tuple[str, object]] = [
    (case_id, arguments["key"])
    for case_id, (refused, arguments) in zip(_BAD_BEGIN_IDS, _BAD_BEGIN_INPUTS)
    if refused == "key"
]

# Refused keys and basis paths that carry a marker standing for a secret
# passed in the wrong argument: (id, value). The refusal must repeat neither.
_SECRET_MARKER = "tok_live_SECRET42"
_ECHO_KEYS: list[tuple[str, str]] = [
    ("lone-surrogate", f"{_SECRET_MARKER}\ud800"),
    ("nul", f"{_SECRET_MARKER}\x00"),
    ("one-past", _SECRET_MARKER + "k" * EFFECT_KEY_MAX_BYTES),
]
_ECHO_PATHS: list[tuple[str, str]] = [
    ("lone-surrogate", f"{_SECRET_MARKER}/\udcff.json"),
    ("nul", f"{_SECRET_MARKER}/\x00.json"),
]


def _assert_no_echo(error: EffectInputInvalid, value: str) -> None:
    """``error`` says nothing of ``value`` and chains no error that holds it
    (a ``UnicodeEncodeError`` keeps the whole input in ``.object``)."""
    for text in (str(error), repr(error), *map(str, error.args)):
        assert value not in text
        assert _SECRET_MARKER not in text
    assert error.__context__ is None
    assert error.__cause__ is None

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
    *[("settled_at", {"settled_at": value}) for _name, value in _BAD_TIMESTAMPS],
]
_BAD_SETTLE_IDS = [
    "key-one-past", "settler-string", "settler-none", "reconciler-string",
    "settled-as-unknown", "settled-as-not-attempted", "settled-as-uppercase",
    "evidence-digest-not-hex", "evidence-digest-bytes",
    *[f"settled-at-{name}" for name, _value in _BAD_TIMESTAMPS],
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
        basis = _basis(registry)

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginAdmitted)
        assert outcome.record == EffectRecord(
            key=_KEY,
            payload_digest=_DIGEST,
            state=EFFECT_STATE_UNKNOWN,
            owner=_OWNER,
            basis=basis,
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

    @pytest.mark.parametrize("key", [key for _id, key in _BAD_KEYS], ids=[i for i, _key in _BAD_KEYS])
    def test_a_read_of_a_key_outside_its_bound_is_refused_typed(self, registry, key) -> None:
        """The read checks the key as the begin and the settle do: a key no
        begin could record is refused, never answered ``None`` by one registry
        and a raw encoding error by another."""
        stored = _admitted(registry)

        with pytest.raises(EffectInputInvalid) as caught:
            registry.get_effect_record(key)

        assert caught.value.input_name == "key"
        assert registry.get_effect_record(_KEY) == stored

    # -- basis ---------------------------------------------------------------

    @pytest.mark.parametrize("count", [1, BASIS_MAX_MEMBERS])
    def test_a_basis_of_one_to_the_bound_is_admitted(self, registry, count) -> None:
        basis = current_basis(registry, *_member_inputs(count))

        record = _admitted(registry, basis=basis)

        assert record.basis == basis
        assert len(basis) == count

    def test_the_basis_keeps_its_order_and_members_without_a_registration_coexist(
        self, registry
    ) -> None:
        basis = current_basis(
            registry,
            BasisInput("z.md", 4),
            BasisInput("a.md", 9, with_generation=True, name_kind="key"),
            BasisInput("m.md", 2, with_registration=True),
        )
        assert basis[1].owner_generation == 0
        assert basis[2].registration is not None

        _admitted(registry, basis=list(basis))

        stored = registry.get_effect_record(_KEY)
        assert stored.basis == basis
        assert isinstance(stored.basis, tuple)

    def test_the_stored_basis_is_the_first_admissions(self, registry) -> None:
        basis = _basis(registry)
        _admitted(registry, basis=basis)

        outcome = _begin(registry, basis=current_basis(registry, *_member_inputs(2)))

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.record.basis == basis
        assert registry.get_effect_record(_KEY).basis == basis

    # -- the basis re-check --------------------------------------------------

    def test_a_begin_whose_input_version_moved_is_refused_stale_and_stores_nothing(
        self, registry
    ) -> None:
        basis = _basis(registry)
        _move_version(registry, basis[0].path)

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert not isinstance(outcome, EffectBeginAdmitted)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.record is None
        assert outcome.stale_members == (basis[0],)
        assert registry.get_effect_record(_KEY) is None

    def test_an_owner_generation_move_with_the_version_unchanged_is_stale(self, registry) -> None:
        """A write grant on the input was reclaimed with no new version: the
        member that read a generation no longer describes the input."""
        basis = _basis(registry)
        _move_owner_generation(registry, basis[0].path)

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.stale_members == (basis[0],)
        assert registry.get_effect_record(_KEY) is None

    def test_a_member_that_read_no_generation_is_not_compared_on_one(self, registry) -> None:
        basis = _basis(registry)
        assert basis[1].owner_generation is None
        _move_owner_generation(registry, basis[1].path)

        assert isinstance(_begin(registry, basis=basis), EffectBeginAdmitted)

    def test_a_member_whose_record_was_registered_again_is_stale(self, registry) -> None:
        """Deleted and registered again at the same version: the version alone
        cannot tell, the registration can."""
        basis = _basis(registry)
        _register_again(registry, basis[1].path)
        again = _basis(registry)[1]
        assert again.version == basis[1].version
        assert again.registration != basis[1].registration

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.stale_members == (basis[1],)
        assert registry.get_effect_record(_KEY) is None

    def test_stated_limit_a_member_without_a_registration_misses_its_input_registered_again(
        self, registry
    ) -> None:
        """The limit the guide states for a member without a registration (the
        registration stays optional): its input is deleted and registered again
        under a new id at the same path and version. The member that carries
        the registration it was read under is refused stale. The member without
        one is found by its path alone, its version matches, and so does the
        owner generation it read (a new record starts where the old one did),
        so the begin is admitted. Passing the registration is what sees it."""
        read = current_basis(
            registry,
            BasisInput("invoice.md", 5, with_registration=True),
            BasisInput("invoice.md", 5, with_generation=True),
        )
        with_registration, without_registration = read
        assert without_registration.registration is None
        _register_again(registry, "invoice.md")
        (row,) = registry.basis_rows((), ("invoice.md",))
        assert row.version == 5
        assert row.registration != with_registration.registration
        assert registry.get_owner_generation(row.artifact_id) == without_registration.owner_generation

        refused = _begin(registry, "with-registration", basis=(with_registration,))
        admitted = _begin(registry, "without-registration", basis=(without_registration,))

        assert isinstance(refused, EffectBeginRefused)
        assert refused.reason == EFFECT_BASIS_STALE_REASON
        assert refused.stale_members == (with_registration,)
        assert registry.get_effect_record("with-registration") is None
        assert isinstance(admitted, EffectBeginAdmitted)
        assert admitted.record.basis == (without_registration,)

    def test_a_member_whose_path_has_no_record_is_stale(self, registry) -> None:
        basis = (*_basis(registry), EffectBasisMember("never-registered.md", 1))

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.stale_members == (basis[2],)
        assert registry.get_effect_record(_KEY) is None

    def test_every_stale_member_is_returned_in_request_order(self, registry) -> None:
        """Never only the first, and in the caller's order, not the paths' nor
        the registry's rows': the caller re-derives from every input that
        moved."""
        register_input(registry, "a.md")
        register_input(registry, "d.md")
        basis = current_basis(
            registry,
            BasisInput("c.md"),
            BasisInput("b.md"),
            BasisInput("a.md", with_generation=True),
            BasisInput("d.md", with_registration=True),
        )
        request_order = [member.path for member in basis]
        row_order = [row.name for row in registry.basis_rows((), request_order)]
        assert row_order != request_order, "precondition: the rows must come back in another order"
        _move_version(registry, "c.md")
        _move_owner_generation(registry, "a.md")
        _register_again(registry, "d.md")

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.stale_members == (basis[0], basis[2], basis[3])

    @pytest.mark.parametrize(
        ("settled_as", "reason"),
        [
            (None, EFFECT_OUTCOME_UNKNOWN_REASON),
            (EFFECT_STATE_CONFIRMED, EFFECT_ALREADY_CONFIRMED_REASON),
            (EFFECT_STATE_REJECTED, EFFECT_KEY_REJECTED_REASON),
        ],
        ids=["unknown", "confirmed", "rejected"],
    )
    def test_a_recorded_key_answers_by_its_record_whatever_the_basis(
        self, registry, settled_as, reason
    ) -> None:
        """A retry whose inputs moved since the first attempt still learns
        what the record says, above all that the first attempt may have
        fired."""
        basis = _basis(registry)
        stored = _admitted(registry, basis=basis) if settled_as is None else _settled(registry, settled_as)
        _move_version(registry, basis[0].path)

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == reason
        assert outcome.record == stored
        assert outcome.stale_members == ()
        assert registry.get_effect_record(_KEY) == stored

    def test_an_input_a_writer_moves_after_the_callers_read_refuses_the_begin(
        self, registry
    ) -> None:
        """The caller reads its inputs, decides, and begins; a writer on
        another thread commits one of them in between."""
        basis = _basis(registry)
        writer = threading.Thread(target=_move_version, args=(registry, basis[1].path), daemon=True)
        writer.start()
        writer.join(timeout=_JOIN_TIMEOUT)
        assert not writer.is_alive(), "the writer never returned"

        outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.stale_members == (basis[1],)
        assert registry.get_effect_record(_KEY) is None

    def test_a_stale_begin_leaves_the_key_fresh_for_a_begin_on_the_current_basis(
        self, registry
    ) -> None:
        stale = _basis(registry)
        _move_version(registry, stale[0].path)
        refused = _begin(registry, basis=stale)
        assert isinstance(refused, EffectBeginRefused)
        assert refused.reason == EFFECT_BASIS_STALE_REASON
        current = _basis(registry)

        outcome = _begin(registry, basis=current)

        assert isinstance(outcome, EffectBeginAdmitted)
        assert outcome.record.basis == current
        assert registry.get_effect_record(_KEY) == outcome.record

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

    @pytest.mark.parametrize("verb", ["begin", "settle", "read"])
    @pytest.mark.parametrize("key", [key for _id, key in _ECHO_KEYS], ids=[i for i, _key in _ECHO_KEYS])
    def test_a_refused_key_is_never_repeated_by_its_error(self, registry, verb, key) -> None:
        """Neither the message nor the repr carries the key, and no encoding
        error that holds it is chained on: a secret passed as a key cannot
        reach a log through the refusal."""
        call = {
            "begin": lambda: _begin(registry, key),
            "settle": lambda: _settle(registry, key),
            "read": lambda: registry.get_effect_record(key),
        }[verb]

        with pytest.raises(EffectInputInvalid) as caught:
            call()

        assert caught.value.input_name == "key"
        _assert_no_echo(caught.value, key)

    @pytest.mark.parametrize("path", [path for _id, path in _ECHO_PATHS], ids=[i for i, _p in _ECHO_PATHS])
    def test_a_refused_basis_path_is_never_repeated_by_its_error(self, registry, path) -> None:
        basis = (*_basis(registry), EffectBasisMember(path, 1))

        with pytest.raises(EffectInputInvalid) as caught:
            _begin(registry, basis=basis)

        assert caught.value.input_name == "basis_members"
        _assert_no_echo(caught.value, path)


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


def test_the_store_holds_the_basis_as_the_shared_text_and_its_digest(registry) -> None:
    """A stored record's basis is the one canonical text every backend
    writes, so the same basis has the same bytes and digest wherever it was
    recorded."""
    if isinstance(registry, ArtifactRegistry):
        pytest.skip("the in-memory registry keeps the record itself, not a stored text")
    record = _admitted(registry)

    row = registry._conn.execute(  # noqa: SLF001 -- the store under test
        "SELECT basis, basis_digest FROM effect_records WHERE key = ?", (_KEY,)
    ).fetchone()

    text = effect_basis_text(record.basis)
    assert tuple(row) == (text, effect_basis_digest(text))


def keeps_a_file(registry: Any) -> bool:
    """Whether the registry's store is a file, as the store itself reports it:
    SQLite names no file for a store it keeps in memory, and the in-memory
    registry has none. Never the registry's type: a SQLite store opened on
    ``:memory:`` forgets every record when it closes. It asks the store the
    way the registry does, so the restart test in
    tests/coordinator/test_effect_records_durability.py is the independent
    check of the durable flag."""
    if isinstance(registry, ArtifactRegistry):
        return False
    (file_backed,) = registry._conn.execute(  # noqa: SLF001 -- the store under test
        "SELECT file <> '' FROM pragma_database_list WHERE name = 'main'"
    ).fetchone()
    return bool(file_backed)


def test_the_admission_says_whether_the_record_survives_a_restart(registry) -> None:
    outcome = _begin(registry)

    assert isinstance(outcome, EffectBeginAdmitted)
    assert outcome.durable is keeps_a_file(registry)


def test_a_refused_begin_adds_no_row(registry) -> None:
    _admitted(registry)
    _begin(registry)
    _begin(registry, digest=_OTHER_DIGEST, owner=_OTHER_OWNER)
    for _refused, arguments in _BAD_BEGIN_INPUTS:
        with pytest.raises(EffectInputInvalid):
            _begin(registry, **{"key": "another-key", **arguments})

    assert _effect_row_count(registry) == 1


def test_a_stale_begin_adds_no_row(registry) -> None:
    basis = _basis(registry)
    _move_version(registry, basis[0].path)

    outcome = _begin(registry, basis=basis)

    assert isinstance(outcome, EffectBeginRefused)
    assert _effect_row_count(registry) == 0


class _UnreadableRecords(Mapping[Any, Any]):
    """The in-memory records map, for a begin that must not read it: every
    read is noted and raises."""

    def __init__(self, read: Callable[..., Any]) -> None:
        self._read = read

    def __getitem__(self, key: Any) -> Any:
        return self._read(key)

    def __iter__(self) -> Iterator[Any]:
        return self._read()

    def __len__(self) -> int:
        return self._read()


def _forbid_basis_lookup(registry: Any, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Replace every read the basis re-check makes with one that is noted and
    raises: ``basis_rows`` on both registries, and the owner generations
    (SQLite's ``_select_owner_generations``, the in-memory records map).
    Returns the reads made."""
    reads: list[str] = []

    def forbidden(name: str) -> Callable[..., Any]:
        def read(*_args: Any, **_kwargs: Any) -> Any:
            reads.append(name)
            raise AssertionError(f"the begin read {name}")

        return read

    monkeypatch.setattr(registry, "basis_rows", forbidden("basis_rows"))
    if isinstance(registry, SqliteArtifactRegistry):
        monkeypatch.setattr(registry, "_select_owner_generations", forbidden("owner generations"))
    else:
        monkeypatch.setattr(registry, "_records", _UnreadableRecords(forbidden("records")))
    return reads


@pytest.mark.parametrize(
    ("settled_as", "reason"),
    [
        (None, EFFECT_OUTCOME_UNKNOWN_REASON),
        (EFFECT_STATE_CONFIRMED, EFFECT_ALREADY_CONFIRMED_REASON),
        (EFFECT_STATE_REJECTED, EFFECT_KEY_REJECTED_REASON),
    ],
    ids=["unknown", "confirmed", "rejected"],
)
def test_a_recorded_key_answers_by_its_record_without_reading_the_basis(
    registry, monkeypatch: pytest.MonkeyPatch, settled_as, reason
) -> None:
    """The record answers first, and the basis is looked up only when the key
    has none: a begin on a recorded key reads no basis row."""
    basis = _basis(registry)
    stored = _admitted(registry, basis=basis) if settled_as is None else _settled(registry, settled_as)
    reads = _forbid_basis_lookup(registry, monkeypatch)

    outcome = _begin(registry, basis=basis, owner=_OTHER_OWNER)

    assert isinstance(outcome, EffectBeginRefused)
    assert outcome.reason == reason
    assert outcome.record == stored
    assert outcome.stale_members == ()
    assert reads == []
    assert registry.get_effect_record(_KEY) == stored


def test_a_begin_outside_the_bounds_is_refused_before_any_basis_lookup(
    registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a fresh key, every bound is checked before the re-check reads a
    row: a basis path SQLite cannot bind never reaches it, and the in-memory
    registry never reads one as stale."""
    basis = _basis(registry)
    reads = _forbid_basis_lookup(registry, monkeypatch)

    for refused, arguments in _BAD_BEGIN_INPUTS:
        with pytest.raises(EffectInputInvalid) as caught:
            _begin(registry, **{"basis": basis, **arguments})
        assert caught.value.input_name == refused

    assert reads == []
    assert _effect_row_count(registry) == 0


def test_in_memory_a_name_two_records_carry_backs_a_member_only_by_its_registration() -> None:
    """The in-memory registry lets two records share a name. A member without
    a registration cannot say which of them it read, so it is stale; a member
    that carries one record's registration is found by it and admitted."""
    registry = ArtifactRegistry()
    for _ in range(2):
        registry.register_artifact(
            Artifact(id=uuid4(), name="shared.md", version=1, content_hash="h-shared"), content=""
        )
    rows = registry.basis_rows((), ("shared.md",))
    assert len(rows) == 2, "precondition: two records carry the name"
    by_path = EffectBasisMember("shared.md", 1)
    by_registration = EffectBasisMember("shared.md", 1, registration=rows[1].registration)

    stale = _begin(registry, "by-path", basis=(by_path,))
    admitted = _begin(registry, "by-registration", basis=(by_registration,))

    assert isinstance(stale, EffectBeginRefused)
    assert stale.reason == EFFECT_BASIS_STALE_REASON
    assert stale.stale_members == (by_path,)
    assert registry.get_effect_record("by-path") is None
    assert isinstance(admitted, EffectBeginAdmitted)
    assert admitted.record.basis == (by_registration,)
    assert _effect_row_count(registry) == 1


def _depth(events: list[str]) -> int:
    return events.count("acquire") - events.count("release")


def test_one_hold_spans_the_basis_read_and_the_insert(
    registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The basis rows are read inside the hold that inserts the record, so no
    writer in this process lands between the compare and the admission."""
    basis = _basis(registry)
    tracker = _TrackingRLock()
    registry._lock = tracker  # noqa: SLF001 -- the seam under test
    read_at_depth: list[int] = []
    real_basis_rows = registry.basis_rows

    def basis_rows(*args: Any, **kwargs: Any) -> Any:
        read_at_depth.append(_depth(tracker.events))
        return real_basis_rows(*args, **kwargs)

    monkeypatch.setattr(registry, "basis_rows", basis_rows)

    outcome = _begin(registry, basis=basis)

    assert isinstance(outcome, EffectBeginAdmitted)
    assert len(read_at_depth) == 1, "the begin did not read the basis rows once"
    assert read_at_depth[0] >= 1, "the basis rows were read outside the begin's hold"
    depths = [_depth(tracker.events[: index + 1]) for index in range(len(tracker.events))]
    assert 0 not in depths[:-1], f"the hold was released before the insert: {tracker.events}"
    assert depths[-1] == 0


def test_a_begin_race_stores_one_row(registry) -> None:
    outcomes, _overlapped = _race_two_begins(registry, _KEY, (_DIGEST, _OTHER_DIGEST))

    assert sum(isinstance(o, EffectBeginAdmitted) for o in outcomes) == 1
    assert _effect_row_count(registry) == 1


def test_only_the_begins_and_the_settles_change_a_record(registry) -> None:
    """No registry member but the two begins and the two settles changes an
    effect record. Every other public member, the takeover included, is driven
    with the arguments the lock-coverage check synthesizes; every record, each
    state included, is unchanged afterwards and no record is added."""
    _admitted(registry, "begun")
    seeded = {
        "begun": registry.get_effect_record("begun"),
        "confirmed": _settled(registry, EFFECT_STATE_CONFIRMED, "confirmed"),
        "rejected": _settled(registry, EFFECT_STATE_REJECTED, "rejected"),
    }
    # ``close`` ends the connection the check reads through and writes no row.
    others = sorted(set(_public_members(type(registry))) - EFFECT_VERBS - _LEASE_VERBS - {"close"})

    for name in others:
        member = inspect.getattr_static(type(registry), name)
        # A property or a plain class attribute, such as a capability flag, is read.
        if isinstance(member, property) or not callable(member):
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
        stale = _basis(registry)
        _move_version(registry, stale[0].path)
        basis = _basis(registry)
        entries_before, sequence_before = len(emitted), registry._seq  # noqa: SLF001
        assert sequence_before > 0

        _admitted(registry, basis=basis)
        _begin(registry, basis=basis)
        refused = _begin(registry, "stale-key", basis=stale)
        assert isinstance(refused, EffectBeginRefused)
        assert refused.reason == EFFECT_BASIS_STALE_REASON
        _settle(registry, settler=_OTHER_OWNER)
        _settle(registry, reconciler=_RECONCILER)
        _settle(registry)
        _settle(registry)
        registry.get_effect_record(_KEY)

        assert (len(emitted), registry._seq) == (entries_before, sequence_before)  # noqa: SLF001
    finally:
        if backend == "sqlite":
            registry.close()
