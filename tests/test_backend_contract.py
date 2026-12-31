# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Drift guards for the generalized backend atomic-boundary contract.

:mod:`ccs.coordinator.backend_contract` is pure documented vocabulary (enums,
frozen dataclasses, string constants) formalizing what a networked registry
backend must provide to re-home the coordinator's atomic boundary. These tests
are the DRIFT GUARDS the plan calls for:

- the member-classification map covers EXACTLY the 80 ``RegistryBase`` +
  ``SqliteExtended`` members — no more, no fewer — so a Protocol member added or
  removed in ``registry_protocol.py`` without a matching contract update FAILS
  CI (bidirectional guard);
- the ``coordinator_epoch`` PROPERTY is present in the map (property-omission
  teeth — ``@runtime_checkable`` cannot see properties, per the #133 lesson);
- every statelessness item names a disposition and ``coordinator_epoch``'s is
  never ``SAFELY_LOST`` (R12);
- a classification value outside the enum is unrepresentable (typed);
- the tier enum has exactly ``TIER_1`` and ``TIER_2``.

The expected 80-member set is FROZEN here (imported from the parity test's own
frozen name-sets), NOT derived from the Protocol at runtime — so a silent
Protocol edit cannot move the goalposts this test guards (the same discipline
``tests/test_registry_protocol_parity.py`` uses).
"""

from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccs.coordinator.backend_contract import (
    BACKEND_SOURCED_LIVENESS,
    EFFECT_CLASSIFICATION,
    EFFECT_LEASE_CLASSIFICATION,
    MEMBER_CLASSIFICATION,
    R9_ATOMIC_BOUNDARY,
    R12_EPOCH,
    R13_CONTENT_POSTURE,
    R14_CREDENTIAL,
    R15_BACKEND_IDENTITY,
    R18_LIVENESS_SOURCE,
    STATELESSNESS_INVENTORY,
    TIER_DECLARATIONS,
    Disposition,
    LivenessSource,
    MemberClass,
    Tier,
    is_liveness_record,
)

# The 80-member expected surface, imported from the parity test's FROZEN
# name-sets (55 base + 15 extended + 9 detection methods + 1 base property). Reusing
# those frozensets means this contract and the Protocol parity share ONE
# source of truth for the surface: if either the parity test or the Protocol
# changes the surface, the two drift guards fire together.
from tests.test_registry_protocol_parity import (  # noqa: E402
    BASE_METHODS,
    BASE_PROPERTIES,
    DETECTION_METHODS,
    EXTENDED_ONLY_METHODS,
)

EXPECTED_MEMBERS = (
    BASE_METHODS | EXTENDED_ONLY_METHODS | DETECTION_METHODS | BASE_PROPERTIES
)


# ---------------------------------------------------------------------------
# Member classification — exactly the 80 Protocol members, no drift
# ---------------------------------------------------------------------------


def test_member_map_covers_exactly_the_protocol_surface() -> None:
    """The classification map keys equal the 80-member Protocol surface EXACTLY
    — no more, no fewer. A member added to (or removed from) ``registry_protocol.py``
    without a matching contract update fails HERE (bidirectional drift guard)."""
    assert set(MEMBER_CLASSIFICATION) == EXPECTED_MEMBERS


def test_member_map_has_exactly_80_members() -> None:
    """Pin the count explicitly: 55 base methods (SB-18 ``commit_all``, the
    WV Unit-2 checkpoint surface — 8 members — then the effect-gate pair read
    ``get_artifact_and_generation``, then the SB-10 comparand read
    ``last_observed_version_for``, then the caller-principal pair
    ``bind_caller_principal`` / ``get_caller_principal``, then the grant
    handoff's transfer-record four ``transfer_grants`` /
    ``get_transfer_record`` / ``set_transfer_status`` /
    ``evict_transfer_records``, then #191's ``claim_checkpoint_registration``,
    then #525's ``forget_agent``, then the basis pair ``basis_rows`` /
    ``commit_cas_if_basis`` added) + 15 extended methods + 9 foreign-write
    detection methods on their own Protocol + 1 base property = 80. Guards
    against a same-size add+remove that would slip past the set-equality check
    on cardinality alone."""
    assert len(MEMBER_CLASSIFICATION) == 80
    assert len(EXPECTED_MEMBERS) == 80


def test_coordinator_epoch_property_is_in_the_map() -> None:
    """The ``coordinator_epoch`` PROPERTY is classified (property-omission teeth,
    the #133 lesson: ``@runtime_checkable`` cannot see properties, so a
    method-only map would silently drop it — the exact gap that lesson exists to
    prevent)."""
    assert "coordinator_epoch" in MEMBER_CLASSIFICATION
    assert "coordinator_epoch" in BASE_PROPERTIES


def test_every_member_has_a_typed_classification() -> None:
    """Every mapped member carries a :class:`MemberClass` enum value — a
    classification outside the enum is unrepresentable (typed, not a bare
    string)."""
    for name, contract in MEMBER_CLASSIFICATION.items():
        assert isinstance(contract.member_class, MemberClass), name
        assert contract.name == name
        assert contract.surface in {"base", "sqlite_extended", "detection"}
        assert contract.rationale  # non-empty rationale authored from service.py


def test_member_surface_matches_the_protocol_split() -> None:
    """Each member's declared ``surface`` matches which Protocol frozenset it
    belongs to: base methods plus the base property are "base", extended-only
    methods are "sqlite_extended", and the detection instrument is its own
    "detection" surface — a backend may implement that one independently, or
    not at all, without losing the coordination surface."""
    base_surface = BASE_METHODS | BASE_PROPERTIES
    for name, contract in MEMBER_CLASSIFICATION.items():
        if name in base_surface:
            assert contract.surface == "base", name
        elif name in DETECTION_METHODS:
            assert contract.surface == "detection", name
        else:
            assert contract.surface == "sqlite_extended", name


def test_the_atomic_class_boundary_members_are_classified_atomic() -> None:
    """The members the service touches INSIDE its atomic mutation paths (authored
    from the ``service.py`` call sites) are ATOMIC_CLASS. This pins the core
    classification decision so a later edit that silently downgrades one to
    READ_ONLY/INDEPENDENT fails."""
    expected_atomic = {
        "commit_cas",
        "commit_cas_if_basis",
        "commit_all",
        "set_artifact_and_content",
        "set_agent_state",
        "set_agent_transient",
        "clear_agent_transient",
        "capture_version_vector",
        "abort_guard",
        "get_state_map",
    }
    actual_atomic = {
        name
        for name, contract in MEMBER_CLASSIFICATION.items()
        if contract.member_class is MemberClass.ATOMIC_CLASS
    }
    assert actual_atomic == expected_atomic


def test_forget_agent_is_classified_independent() -> None:
    """``forget_agent`` runs outside the atomic boundary: it never removes a
    write grant, the only row ``other_holder`` arbitrates on. Pins the
    classification so a later edit that moves it fails here."""
    assert MEMBER_CLASSIFICATION["forget_agent"].member_class is MemberClass.INDEPENDENT


def test_effect_verbs_are_classified_apart_and_outside_the_boundary() -> None:
    """The effect-outcome record's verbs have their own map, so the coordination
    map keeps its exact size and a binding that hosts the coordination surface
    is not made to host them. Begin and settle are each one atomic step of
    their own, never part of the single-writer step; the read mutates nothing."""
    assert {name: contract.member_class for name, contract in EFFECT_CLASSIFICATION.items()} == {
        "effect_begin": MemberClass.INDEPENDENT,
        "effect_settle": MemberClass.INDEPENDENT,
        "get_effect_record": MemberClass.READ_ONLY,
    }
    for name, contract in EFFECT_CLASSIFICATION.items():
        assert contract.name == name
        assert contract.surface == "effect", name
        assert contract.rationale, name
    assert not set(EFFECT_CLASSIFICATION) & set(MEMBER_CLASSIFICATION)


def test_the_lease_members_are_classified_apart_from_the_effect_records() -> None:
    """A backend that keeps effect records is not made to host leases, and no
    lease member is part of the single-writer step."""
    assert {name: contract.member_class for name, contract in EFFECT_LEASE_CLASSIFICATION.items()} == {
        "offers_effect_leases": MemberClass.READ_ONLY,
        "effect_begin_leased": MemberClass.INDEPENDENT,
        "effect_settle_attempt": MemberClass.INDEPENDENT,
        "effect_takeover": MemberClass.INDEPENDENT,
        "effect_renew": MemberClass.INDEPENDENT,
        "serve_effect_leases": MemberClass.INDEPENDENT,
    }
    for name, contract in EFFECT_LEASE_CLASSIFICATION.items():
        assert (contract.name, contract.surface) == (name, "effect_lease")
        assert contract.rationale, name
    assert not set(EFFECT_LEASE_CLASSIFICATION) & (set(MEMBER_CLASSIFICATION) | set(EFFECT_CLASSIFICATION))


def test_classification_enum_has_exactly_three_classes() -> None:
    """The member-class taxonomy is exactly {ATOMIC_CLASS, INDEPENDENT,
    READ_ONLY} — a value outside it cannot be represented."""
    assert {m.name for m in MemberClass} == {
        "ATOMIC_CLASS",
        "INDEPENDENT",
        "READ_ONLY",
    }


# ---------------------------------------------------------------------------
# R11 statelessness inventory + R12 epoch never-safely-lost
# ---------------------------------------------------------------------------


def test_every_state_item_names_a_typed_disposition() -> None:
    """Every statelessness item names a :class:`Disposition` — nothing implicit
    (R11: every listed state has a stated re-home or safe-loss disposition)."""
    assert STATELESSNESS_INVENTORY  # non-empty
    for item in STATELESSNESS_INVENTORY:
        assert isinstance(item.disposition, Disposition), item.name
        assert item.consequence  # the stated consequence if it does not re-home


def test_coordinator_epoch_is_must_rehome_and_never_safely_lost() -> None:
    """``coordinator_epoch``'s disposition is MUST_REHOME and — the R12 assertion
    — is NEVER ``SAFELY_LOST`` (losing it invalidates every client-carried token
    at once)."""
    epoch_items = [
        item for item in STATELESSNESS_INVENTORY if item.name == "coordinator_epoch"
    ]
    assert len(epoch_items) == 1, "coordinator_epoch must appear exactly once"
    (epoch_item,) = epoch_items
    assert epoch_item.disposition is Disposition.MUST_REHOME
    assert epoch_item.disposition is not Disposition.SAFELY_LOST


def test_effect_records_must_rehome_and_never_span_the_effect() -> None:
    """The effect records re-home with the registry: a failover that forgot a
    begun key would admit the retry and fire the effect twice. The item also
    states that no critical section spans the external effect, the property a
    re-homed backend must keep."""
    items = [item for item in STATELESSNESS_INVENTORY if item.name == "effect records"]
    assert len(items) == 1, "effect records must appear exactly once"
    (item,) = items
    assert item.disposition is Disposition.MUST_REHOME
    assert item.location == "durable_registry"
    consequence = item.consequence.lower()
    assert "never spans the external effect" in consequence
    assert "begin commits before the effect" in consequence
    assert "settle is fenced" in consequence
    assert "who holds a leased key is on its record" in consequence


def test_when_a_lease_ends_is_derived_again_as_a_full_lease() -> None:
    """Lost with the process, and never read as an ended lease."""
    (item,) = [item for item in STATELESSNESS_INVENTORY if item.name == "effect lease ends"]
    assert item.disposition is Disposition.DERIVABLE
    assert "one full lease again" in item.consequence


def test_disposition_enum_has_exactly_three_values() -> None:
    assert {d.name for d in Disposition} == {
        "MUST_REHOME",
        "DERIVABLE",
        "SAFELY_LOST",
    }


# ---------------------------------------------------------------------------
# R10 tiers
# ---------------------------------------------------------------------------


def test_tier_enum_has_exactly_tier_1_and_tier_2() -> None:
    """Exactly two tiers (R10) — TIER_1 full-tuple and TIER_2 lease-decomposed."""
    assert {t.name for t in Tier} == {"TIER_1", "TIER_2"}


def test_tier_declarations_cover_both_tiers() -> None:
    assert set(TIER_DECLARATIONS) == {Tier.TIER_1, Tier.TIER_2}
    assert TIER_DECLARATIONS[Tier.TIER_1].ha_qualifies is True
    assert TIER_DECLARATIONS[Tier.TIER_2].ha_qualifies is False


def test_tier_1_decides_a_version_cas_per_artifact() -> None:
    """Tier 2's text says so in its first words. Tier 1's has to say it too: a
    version kept for a whole workspace would refuse writers of other files."""
    assert (
        "A version CAS is decided per artifact, never per workspace, and a refused one moves nothing."
        in TIER_DECLARATIONS[Tier.TIER_1].backend_must_provide
    )


# ---------------------------------------------------------------------------
# R9 atomic boundary — fence admit-on-absent reproduced exactly
# ---------------------------------------------------------------------------


def test_r9_boundary_names_the_three_tuple_legs() -> None:
    """The boundary names all three legs — version-CAS + grant arbitration +
    fence — not the version compare alone."""
    assert len(R9_ATOMIC_BOUNDARY.tuple_elements) == 3
    joined = " ".join(R9_ATOMIC_BOUNDARY.tuple_elements).lower()
    assert "version-cas" in joined
    assert "grant arbitration" in joined
    assert "read-generation fence" in joined


def test_r9_fence_admit_on_absent_is_stated_exactly() -> None:
    """The admit-on-absent asymmetry is reproduced EXACTLY (the fence-parity
    lesson — it has drifted once before): an ABSENT read_generation is ADMITTED
    (version-CAS arbitrates); only a PRESENT-and-superseded one is REJECTED."""
    text = R9_ATOMIC_BOUNDARY.fence_admit_on_absent
    assert "ABSENT read_generation is ADMITTED" in text
    assert "version-CAS arbitrates" in text
    assert "superseded" in text and "REJECTED" in text
    # The load-bearing `is not None` predicate is named (not treated as defensive).
    assert "is not None" in text


def test_r9_reference_semantics_include_the_same_lock_sweep() -> None:
    """Reference semantics = the single-process serialization AS A WHOLE — atomic
    mutations PLUS the same-lock sweep — and liveness eviction is stated to be a
    separate same-lock sweep, NOT inside commit_cas's transaction."""
    assert "as a whole" in R9_ATOMIC_BOUNDARY.reference_semantics.lower()
    assert "sweep" in R9_ATOMIC_BOUNDARY.reference_semantics.lower()
    note = R9_ATOMIC_BOUNDARY.liveness_eviction_note.lower()
    assert "separate" in note and "sweep" in note
    assert "not read inside commit_cas" in note
    # True of a backend that keeps the time as well: it sweeps by itself.
    assert "a commit compares no stamp with a clock" in note
    assert "where the backend keeps the time" in note


def test_r9_names_two_constructions_that_are_not_the_atomic_step() -> None:
    """One UPDATE guarded by the version decides its other checks on an old
    snapshot, and a merge gives each of the three values a winner of its own.
    The first names the test that shows it, which has to exist."""
    single_update, merge = R9_ATOMIC_BOUNDARY.anti_patterns
    for phrase in (
        "UPDATE ... WHERE version = ?", "Its version check is atomic", "READ COMMITTED",
        "the holder check misses a grant", "the check for a reclaimed claim misses a reclaim",
        "PostgreSQL 18 manual, 13.2.1", "(7.8.4)",
    ):
        assert phrase in single_update, phrase
    test, path = re.search(r"(test_\w+) shows in (tests/\S+\.py)\.", single_update).groups()
    assert f"def {test}(" in (Path(__file__).parent.parent / path).read_text(encoding="utf-8")

    assert "CRDT" in merge and "last writer wins" in merge
    assert "for the version, the grant state or the owner generation" in merge


@pytest.mark.parametrize(
    ("member", "states"),
    [
        ("abort_guard", "each call made inside it is a transaction of its own"),
        ("get_state_map", "a grant that would make a second writer is refused by a unique index"),
        ("get_state_map", "of two coordinators asked for a free file one is refused, naming the other's writer"),
        ("get_state_map", "A fetch still reads it and grants in a later call"),
        ("get_transfer_record", "a giver whose handoff landed through another coordinator is refused"),
        ("get_transfer_record", "A compare-and-swap commit still reads the record first and lands in a later call"),
        ("close", "the Postgres registry opens no new connection for it"),
    ],
)
def test_the_contract_states_what_the_postgres_registry_does(member: str, states: str) -> None:
    """``abort_guard`` orders the callers of one registry, so the two checks
    the service makes inside it say what a second coordinator can do to them.
    ``close`` is terminal on every registry that has it."""
    assert states in MEMBER_CLASSIFICATION[member].rationale


# ---------------------------------------------------------------------------
# R18 / R12 / R13 / R14 / R15 obligation records exist and are honest
# ---------------------------------------------------------------------------


def test_r18_states_whose_clock_and_what_a_backend_must_meet() -> None:
    """R18: the caller-tick source is one coordinator's clock; a backend that
    keeps the time takes durations and never an instant; a lease of its own
    conforms only under a stated condition."""
    assert "caller-supplied" in R18_LIVENESS_SOURCE.shipped_source.lower()
    assert "single coordinator" in R18_LIVENESS_SOURCE.shipped_source.lower()
    assert "the store's own clock" in BACKEND_SOURCED_LIVENESS.shipped_source.lower()
    for record in (R18_LIVENESS_SOURCE, BACKEND_SOURCED_LIVENESS):
        requirement = record.requirement.lower()
        assert "a caller sends durations, never instants" in requirement
        assert "not stored and not compared" in requirement
        assert "never recomputed from a clock" in requirement
        (lease,) = [source for source in record.conforming_sources if "lease" in source]
        assert "only" in lease and "survives_authority_failover = True" in lease
        assert "LivenessSourceMismatch" in record.non_conforming


@pytest.mark.parametrize(
    ("value", "is_record"),
    [
        (R18_LIVENESS_SOURCE, True),
        (BACKEND_SOURCED_LIVENESS, True),
        (None, False),
        (LivenessSource.CALLER_TICKS, False),
        (SimpleNamespace(source=LivenessSource.CALLER_TICKS, survives_authority_failover=False), False),
        (replace(R18_LIVENESS_SOURCE, source="caller_ticks"), False),
        (replace(R18_LIVENESS_SOURCE, survives_authority_failover=None), False),
        (replace(R18_LIVENESS_SOURCE, survives_authority_failover=1), False),
    ],
    ids=["caller-ticks", "backend-sourced", "none", "a-bare-source", "a-look-alike", "untyped-source", "unstated", "not-a-bool"],
)
def test_only_a_whole_record_counts_as_a_liveness_declaration(value: object, is_record: bool) -> None:
    assert is_liveness_record(value) is is_record


def test_r12_epoch_backend_is_monotonic_int_local_stays_uuid() -> None:
    """R12: a backend's epoch is an integer that only rises; the shipped local
    epoch stays an opaque uuid4 string."""
    assert "monotonic" in R12_EPOCH.backend_contract.lower()
    assert "uuid4" in R12_EPOCH.shipped_local.lower()


def test_r12_names_every_event_that_advances_the_epoch_and_what_does_not() -> None:
    """The one event a shipped registry carries out is the explicit advance,
    and the text says so for each of the others."""
    assert [event for event, _ in R12_EPOCH.advancing_events] == [
        "an explicit advance",
        "a second coordinator taking over a tenant",
        "another server taking over the store",
    ]
    explicit, *others = (what for _, what in R12_EPOCH.advancing_events)
    assert "advance_epoch" in explicit and "PostgresArtifactRegistry" in explicit
    assert all("No shipped registry does this" in what for what in others)
    assert "read again" in R12_EPOCH.advance_cost
    assert "PostgresArtifactRegistry compares it in the step that commits" in R12_EPOCH.advance_cost
    assert "names none, and an advance does not stop it" in R12_EPOCH.advance_cost
    for not_one in ("restart", "reconnect", "first bind"):
        assert not_one in R12_EPOCH.backend_contract, not_one


def test_r12_states_the_rule_after_a_restore_beside_its_limits() -> None:
    assert "advance every tenant's epoch once" in R12_EPOCH.restore_rule
    assert "clock was set back" in R12_EPOCH.restore_rule
    assert "runs behind the clock of the server that gave them out" in R12_EPOCH.restore_rule
    assert "one a second" in R12_EPOCH.restore_rule


def test_r12_a_token_the_store_never_issued_is_neither_stale_nor_absent() -> None:
    """Moving a workspace from SQLite leaves its clients holding a uuid4
    label, and upgrading a Postgres store leaves them its id. No comparison
    with a number can call either older."""
    for unissued in ("uuid4 label", "the store's own id", "a number above the store's own"):
        assert unissued in R12_EPOCH.unissued_token, unissued
    assert "neither stale nor absent" in R12_EPOCH.unissued_token


def test_r13_content_posture_is_hash_only_with_declared_retention() -> None:
    """R13: hash-only baseline; retention is a declared opt-in that widens the
    disclosure surface."""
    assert "hash-only" in R13_CONTENT_POSTURE.baseline.lower()
    assert "retain_versions=true" in R13_CONTENT_POSTURE.retention_capability.lower()
    assert "widen" in R13_CONTENT_POSTURE.disclosure_note.lower()


def test_r14_r15_are_documented_obligations_only() -> None:
    """R14/R15 are documented obligations with typed placeholders — the module
    carries their vocabulary without any networked/connect code."""
    assert R14_CREDENTIAL.requirement_id == "R14"
    assert "0600" in R14_CREDENTIAL.obligation
    assert "O_NOFOLLOW" in R14_CREDENTIAL.discipline
    assert R15_BACKEND_IDENTITY.requirement_id == "R15"
    assert "fingerprint" in R15_BACKEND_IDENTITY.obligation.lower()
    assert "fail-closed" in R15_BACKEND_IDENTITY.obligation.lower()


# ---------------------------------------------------------------------------
# Non-goal (R2 trip-wire) + no networked code — module hygiene
# ---------------------------------------------------------------------------


def test_module_states_the_never_own_the_store_non_goal() -> None:
    """R2 trip-wire: the module docstring states the never-own-the-durable-store
    non-goal ("operated infrastructure we depend on, never a store we ship")."""
    import ccs.coordinator.backend_contract as mod

    assert mod.__doc__ is not None
    doc = mod.__doc__.lower()
    assert "never" in doc and "store we ship" in doc


# A surface size written as prose. The hyphenated form is the idiom both files
# use for "a surface of N members"; the spaced form also appears for a group
# that is NOT the surface ("the WV Unit-2 checkpoint surface - 8 members"), so
# the two are matched separately rather than with one looser pattern.
_HYPHENATED_CLAIM = re.compile(r"(\d+)-member\b")
_SPACED_CLAIM = re.compile(r"(\d+) members\b")
# The breakdown that explains a total: "(45 methods + 1 property)", "(+13
# methods)". These are what a reader consults to learn which Protocol owns what.
_BREAKDOWN = re.compile(r"(\d+) (?:methods|method|properties|property)\b")


def _read(path: str) -> str:
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def test_every_member_count_written_in_prose_matches_the_frozen_sets() -> None:
    """Prose counts drift because nothing reads them. This reads all of them.

    The surface size has one source of truth, the frozen name sets above, and
    it is restated in prose in both files. Nothing checked any of those
    restatements, so a wrong one was invisible to the suite and to the linter
    -- which is how the surface sentence came to claim the all-three-Protocol
    total for a two-Protocol surface until a human noticed (PR #204).

    Deliberately a SWEEP rather than one assertion per known sentence. The
    first draft of this guard was per-sentence, and it silently missed a third
    restatement and all four breakdown figures; a restatement added tomorrow would
    have been missed the same way. Matching every occurrence means a new one is
    covered by construction, and the ordered comparison below means an added or
    deleted restatement fails here rather than passing unnoticed.

    Two counts are in play and they are not interchangeable, which is the trap
    that turned a stale figure into a wrong one:

    * the SURFACE is ``RegistryBase`` + ``SqliteExtended``, because the
      detection members deliberately sit on their own ``ForeignWriteDetection``;
    * the CLASSIFICATION covers all three.

    Reword past these patterns and this fails rather than quietly ceasing to
    guard -- an unexpected match list is the failure being prevented, so make
    the update on purpose.
    """
    import ccs.coordinator.backend_contract as mod

    surface = len(BASE_METHODS | EXTENDED_ONLY_METHODS | BASE_PROPERTIES)
    everything = len(EXPECTED_MEMBERS)

    assert mod.__file__ is not None
    module_src = _read(mod.__file__)

    # Ordered, exhaustive: an added or removed restatement changes the list.
    assert [int(n) for n in _HYPHENATED_CLAIM.findall(module_src)] == [
        surface,  # the module docstring's SURFACE sentence
        everything,  # MEMBER_CLASSIFICATION's own docstring
    ], "a hyphenated member count in backend_contract.py is wrong or unaccounted for"
    assert [int(n) for n in _SPACED_CLAIM.findall(module_src)] == [
        everything  # the classification comment's total
    ], "a spaced member count in backend_contract.py is wrong or unaccounted for"

    # The breakdown that must sum to that total. Guarding only the total lets a
    # member move between Protocols without anything noticing: the sum is
    # unchanged and the explanation is now wrong.
    assert [int(n) for n in _BREAKDOWN.findall(module_src)] == [
        len(BASE_METHODS),
        len(BASE_PROPERTIES),
        len(EXTENDED_ONLY_METHODS),
        len(DETECTION_METHODS),
    ], "the per-Protocol breakdown in backend_contract.py no longer sums as written"


def test_this_suites_own_prose_states_the_real_member_count() -> None:
    """The guard above reads the module; this file restates the count too.

    Three times, in its header, above the frozen set, and in a test docstring --
    and the file that pins the size is the last place a reader expects to find
    a stale one. Unordered, because every hyphenated claim here means the same
    whole surface, so a new correct mention is not a failure.
    """
    claims = {int(n) for n in _HYPHENATED_CLAIM.findall(_read(__file__))}
    assert claims == {len(EXPECTED_MEMBERS)}, (
        f"this file's own prose claims {sorted(claims)} members"
    )


def test_module_imports_no_networked_code() -> None:
    """The module is pure vocabulary — it imports no I/O, networking, or higher
    layers. Guards against a networked dependency creeping in."""
    import ccs.coordinator.backend_contract as mod

    source = mod.__file__
    assert source is not None
    with open(source, encoding="utf-8") as fh:
        text = fh.read()
    for forbidden in ("import socket", "import ssl", "import urllib", "import http", "requests"):
        assert forbidden not in text, forbidden


def test_r9_fence_capture_survives_every_peer_fetch() -> None:
    """The captured generation is the zombie's side of the fence check, and it
    is written only by the zombie's OWN claim: a peer's fetch that downgrades
    it to SHARED captures nothing, and a peer's fetch never rewrites an
    already-SHARED holder — so a superseded value survives, and the refusal
    stays sticky, until the zombie's own re-read or re-acquire. Two pins keep
    the clause from drifting back to the trigger-only rule."""
    text = R9_ATOMIC_BOUNDARY.fence_admit_on_absent
    assert "captures nothing" in text
    assert "never rewrites an already-SHARED holder" in text


def test_set_agent_state_member_contract_states_the_capture_rule() -> None:
    """The ``set_agent_state`` member contract carries the capture rule the
    registries implement: capture rides the agent's OWN claim-establishing
    transition, and a transition OUT of M/E captures nothing."""
    rationale = MEMBER_CLASSIFICATION["set_agent_state"].rationale
    assert "OWN claim" in rationale
    assert "captures nothing" in rationale
