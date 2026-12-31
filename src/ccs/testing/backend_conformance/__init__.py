# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The executable backend conformance kit, packaged.

The kit (:mod:`ccs.testing.backend_conformance.kit`) checks a
:class:`~ccs.coordinator.registry_protocol.RegistryBase` implementation against
the atomic-boundary contract in :mod:`ccs.coordinator.backend_contract`: a
backend gets an executable target, not just a prose contract, and the two
shipped registries are each checked at the tier they declare.

It ships inside the package so a backend outside this repository can run the
same scenarios against an installed wheel, without this repository's test
tree. The kit imports and runs without pytest.

Two shipped arms:

- :class:`~ccs.coordinator.sqlite_registry.SqliteArtifactRegistry` declares
  **Tier-1** (:data:`ccs.coordinator.backend_contract.Tier.TIER_1`): the full
  single-writer tuple under one ``BEGIN IMMEDIATE`` transaction, plus durable
  restart survival of ``session_meta`` and pins.
- :class:`~ccs.coordinator.registry.ArtifactRegistry` (in memory) hosts the
  whole atomic boundary in one process, so it passes every MUST-MATCH
  scenario, and it declares restart **LOSS**: a fresh instance is a fresh,
  empty store. The kit checks that loss as declared, never as a bug.

**MUST-MATCH and BACKEND-DEFINED are split in the API, not by convention.**
A MUST-MATCH scenario (``assert_*``) takes only a
:class:`~ccs.testing.backend_conformance.kit.RegistryFactory` and asserts the
same correctness property on every arm. A BACKEND-DEFINED scenario
(``assert_declared_*``) also takes the arm's
:class:`~ccs.testing.backend_conformance.kit.RestartDeclaration` and asserts
the arm behaves as its own declaration says, so it cannot assert that two arms
behave alike.

**What the concurrency arm proves.** The concurrency scenarios use two
independent SQLite handles on one WAL database file inside one process: a real
two-connection race against a shared durable store, but not a cross-process
one, since both handles share the process and the OS page cache. The kit's
``SqliteFactory`` opens those handles without the store's single-writer lock,
which would otherwise refuse the second, so what they prove is what the
store's own transactions arbitrate. The coordinator's cross-process path is
exercised over HTTP by the end-to-end suites, which test the server, not the
registry.

**Two scenarios need a second process.**
:func:`~ccs.testing.backend_conformance.kit.assert_liveness_is_backend_sourced`
is for a backend whose store keeps the time
(:attr:`ccs.coordinator.backend_contract.LivenessSource.BACKEND_SOURCED`). It
opens the store from a process whose clock is an hour out, so the backend also
passes a :class:`~ccs.testing.backend_conformance.kit.StoreClockArm`.
:func:`~ccs.testing.backend_conformance.kit.assert_epoch_stale_rejected_inside_step`
is for a registry that declares ``compares_coordinator_epoch = True``. It
commits in one process while another advances the store's number, so the
backend also passes what opens the store there. Two more scenarios for such a
registry run in one process: a commit that names no number where one is
required, and one that names a number the store never gave out.

**One scenario asks the store.**
:func:`~ccs.testing.backend_conformance.kit.assert_arbitration_path_has_zero_retries`
is for a backend whose store can count the commits it was asked to decide. The
backend passes what reads that number.

Reasons are matched as ``reason == CONSTANT`` against the wire-stable constants
in :mod:`ccs.core.exceptions` and the ``ConflictDetail`` literal set, never as
a substring of a message. In a concurrency scenario the only hard assertion is
the correctness property: a ``threading.Barrier`` forces the race window, and
threads that did not overlap raise a :class:`RuntimeWarning`, never a failure,
since a constrained runner may serialize them.
"""
