# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The coordinator epoch a commit names, compared by a real Postgres store.

A commit names the number its view was read under. The store compares it with
its own in the step that commits, after every other check, and takes turns with
an advance, so whichever of the two comes second sees the first. The tests run
the store's own functions as the coordinator's login role, on each of the four
commit calls, and force the order of two callers in different processes with a
lock that the first one still holds.

The tests need ``CCS_TEST_PG_DSN`` and the ``coherent-row`` extra.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres.provisioning import render_upgrade_sql
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry, PostgresBindingError
from ccs.coordinator.registry_protocol import BasisMoved, CheckpointMember, HeldCommitRequest
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import CasRetryable, CasUnissuable, EpochRefused
from ccs.core.states import MESIState
from ccs.core.types import (
    CasCorruption,
    CommitAllEntry,
    ConflictDetail,
    EpochClaim,
    MultiCommitConflict,
    MultiCommitResult,
    WorkspaceRestoreWrite,
)
from ccs.testing.backend_conformance.kit import epochs_never_given_out
from tests.conformance import _pg_races as races
from tests.coordinator.test_postgres_provisioning import _kept_script

pytestmark = pytest.mark.real_substrate

_CALLS = ("commit_cas", "commit_cas_if_basis", "commit_all", "commit_held")
_EACH_CALL = pytest.mark.parametrize("call", _CALLS)


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


@dataclass(frozen=True)
class _Refused:
    """Why a commit was refused, and the two numbers the refusal carries."""

    reason: str
    named: str | None = None
    stores: str | None = None


@dataclass(frozen=True)
class _Commit:
    """A commit of one file, off version 1 unless said otherwise. Answers the
    version it landed, or the refusal."""

    call: str
    artifact: UUID
    agent: UUID
    claim: EpochClaim | None = None
    version: int = 1

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> int | _Refused:
        if ctx is not None:
            ctx.delay()
        try:
            return _told(self._sent_to(registry), self.artifact)
        except EpochRefused as refused:
            return _Refused(refused.reason, refused.named_epoch, refused.store_epoch)
        except CasUnissuable as refused:
            return _Refused(refused.reason)
        except CasRetryable as refused:
            return _Refused(refused.cause)

    def _sent_to(self, registry: PostgresArtifactRegistry) -> Any:
        target = {"artifact_id": self.artifact, "agent_id": self.agent}
        given = {"expected_version": self.version, "content_hash": "new"}
        if self.call == "commit_held":
            registry.commit_held(HeldCommitRequest(**target, identity=self.agent, **given), epoch_claim=self.claim)
            return self.version + 1
        if self.call == "commit_all":
            return registry.commit_all(self.agent, {self.artifact: CommitAllEntry(**given)}, epoch_claim=self.claim)
        if self.call == "commit_cas_if_basis":
            basis = {self.artifact: self.version}
            return registry.commit_cas_if_basis(basis, **target, **given, epoch_claim=self.claim)
        return registry.commit_cas(**target, **given, epoch_claim=self.claim)


def _told(answer: Any, artifact: UUID) -> int | _Refused:
    if isinstance(answer, MultiCommitResult):
        return answer.versions[artifact]
    if isinstance(answer, MultiCommitConflict):
        answer = answer.per_artifact[artifact]
    if isinstance(answer, ConflictDetail):
        return _Refused(answer.reason, answer.named_epoch, answer.store_epoch)
    if isinstance(answer, (BasisMoved, CasCorruption)):
        return _Refused(type(answer).__name__)
    return answer if isinstance(answer, int) else answer[0].version


@dataclass(frozen=True)
class _Advance:
    """An advance made by a contender's own registry."""

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> str:
        ctx.delay()
        return registry.advance_epoch("a contender's")


def _held_file(store: races.RaceStore) -> tuple[UUID, UUID]:
    """A file at version 1 and the agent that holds it for writing, which each
    of the four calls takes a commit from."""
    agent = uuid4()
    return store.seed(MESIState.EXCLUSIVE, [agent]), agent


def _kept(store: races.RaceStore) -> dict[str, list[str]]:
    """Every row but the anchors' and the counts of refusals."""
    return {table: rows for table, rows in store.everything().items() if table not in ("anchor", "conflict_counters")}


# --- one commit after another call --------------------------------------------------------


@_EACH_CALL
def test_a_commit_that_names_a_number_from_before_an_advance_is_refused(store: races.RaceStore, call: str) -> None:
    """With both numbers. It changes nothing and is counted once. The same
    commit lands under the store's own number."""
    artifact, agent = _held_file(store)
    with store.registry() as registry:
        old = registry.coordinator_epoch
        new = registry.advance_epoch("a drill")
        before = _kept(store)
        assert _Commit(call, artifact, agent, EpochClaim(old))(None, registry) == _Refused("epoch_stale", old, new)
        assert _kept(store) == before
        assert store.rows(artifact).refusals == {(agent, "epoch_stale"): 1}
        assert _Commit(call, artifact, agent, EpochClaim(new, required=True))(None, registry) == 2


@_EACH_CALL
def test_a_commit_that_names_none_is_refused_only_where_one_is_required(store: races.RaceStore, call: str) -> None:
    """Anything but a plain no counts as required, a missing word too."""
    artifact, agent = _held_file(store)
    with store.registry() as registry:
        new = registry.advance_epoch("a drill")
        before = _kept(store)
        for asked in (True, None):
            refused = _Commit(call, artifact, agent, EpochClaim(None, required=asked))(None, registry)
            assert refused == _Refused("epoch_required", None, new)
        assert _kept(store) == before
        assert store.rows(artifact).refusals == {(agent, "epoch_required"): 2}
        assert _Commit(call, artifact, agent)(None, registry) == 2


def test_the_store_itself_takes_a_missing_word_as_required(store: races.RaceStore) -> None:
    """From SQL, where the binding's own reading of it does not run."""
    artifact, agent = _held_file(store)
    with store.registry():
        pass
    with store.owner() as conn:
        for call in _CALLS:
            ((outcome,),) = conn.execute(*_as_sql(store, _Commit(call, artifact, agent), "NULL, NULL")).fetchall()
            assert outcome == "epoch_required", call
    assert store.rows(artifact).version == 1


@_EACH_CALL
def test_a_number_the_store_cannot_have_given_out_is_no_old_one(store: races.RaceStore, call: str) -> None:
    """Neither old nor missing, and not counted: the same call is refused
    again."""
    artifact, agent = _held_file(store)
    with store.registry() as registry:
        before = store.everything()
        for value in epochs_never_given_out(int(registry.coordinator_epoch)):
            refused = _Commit(call, artifact, agent, EpochClaim(value, required=True))(None, registry)
            assert refused == _Refused("cas_unissuable"), ascii(value)
        after = store.everything()
    assert {table for table in after if after[table] != before[table]} == {"anchor"}


def test_a_number_is_compared_as_a_number(store: races.RaceStore) -> None:
    """As text, 9 comes after 10."""
    artifact, agent = _held_file(store)
    with store.owner() as conn:
        conn.execute(f"UPDATE {store.roles.schema}.coordinator_epochs SET epoch = 10")
    with store.registry() as registry:
        for call in _CALLS:
            assert _Commit(call, artifact, agent, EpochClaim("9"))(None, registry) == _Refused("epoch_stale", "9", "10")


# --- the order of the checks --------------------------------------------------------------


def _moved_by_a_peer(store: races.RaceStore, artifact: UUID) -> None:
    with store.owner() as conn:
        conn.execute(
            f"UPDATE {store.roles.schema}.artifacts SET version = version + 1 WHERE artifact_id = %s", (artifact.hex,)
        )


def _taken_by_a_peer(store: races.RaceStore, artifact: UUID) -> None:
    """Its row says so, and no call that would do more to the artifact ran."""
    with store.owner() as conn:
        conn.execute(
            f"UPDATE {store.roles.schema}.agent_states SET agent = %s WHERE artifact_id = %s",
            (uuid4().hex, artifact.hex),
        )


def _reclaimed(store: races.RaceStore, artifact: UUID) -> None:
    with store.owner() as conn:
        conn.execute(
            f"UPDATE {store.roles.schema}.artifacts SET owner_generation = owner_generation + 1 "
            "WHERE artifact_id = %s", (artifact.hex,)
        )


_EARLIER_CHECKS = {
    "commit_cas": {
        _moved_by_a_peer: "version_mismatch", _taken_by_a_peer: "other_holder", _reclaimed: "stale_read_generation",
    },
    "commit_cas_if_basis": {_moved_by_a_peer: "BasisMoved", _taken_by_a_peer: "other_holder"},
    "commit_all": {
        _moved_by_a_peer: "version_mismatch", _taken_by_a_peer: "other_holder", _reclaimed: "stale_read_generation",
    },
    "commit_held": {_moved_by_a_peer: "commit_version_moved"},
}


@_EACH_CALL
@pytest.mark.parametrize("token", ["old", "none", "never-given-out"])
def test_every_other_check_comes_before_the_epoch(store: races.RaceStore, call: str, token: str) -> None:
    with store.registry() as registry:
        old = registry.coordinator_epoch
        registry.advance_epoch("a drill")
        claim = EpochClaim({"old": old, "none": None, "never-given-out": "no number"}[token], required=True)
        for happened, reason in _EARLIER_CHECKS[call].items():
            artifact, agent = _held_file(store)
            happened(store, artifact)
            assert _Commit(call, artifact, agent, claim)(None, registry) == _Refused(reason), happened.__name__
        if call != "commit_held":
            artifact, agent = _held_file(store)
            ahead = "BasisMoved" if call == "commit_cas_if_basis" else "CasCorruption"
            assert _Commit(call, artifact, agent, claim, version=5)(None, registry) == _Refused(ahead)


def test_a_batch_is_judged_against_one_number_after_every_members_own_checks(store: races.RaceStore) -> None:
    """A member refused for itself is named alone. Otherwise every member
    carries the refusal, is counted once, and none lands."""
    agent = uuid4()
    first, second = store.seed(), store.seed()
    writes = {first: CommitAllEntry(1, "new"), second: CommitAllEntry(1, "new")}
    with store.registry() as registry:
        old = registry.coordinator_epoch
        new = registry.advance_epoch("a drill")
        behind = registry.commit_all(agent, {**writes, second: CommitAllEntry(0, "new")}, epoch_claim=EpochClaim(old))
        assert behind == MultiCommitConflict({second: ConflictDetail("version_mismatch", 1)})

        refusal = ConflictDetail("epoch_stale", 1, named_epoch=old, store_epoch=new)
        refused = registry.commit_all(agent, writes, epoch_claim=EpochClaim(old))
        assert refused == MultiCommitConflict({first: refusal, second: refusal})
        with pytest.raises(CasUnissuable):
            registry.commit_all(agent, writes, epoch_claim=EpochClaim("no number"))
        assert registry.conflict_outcome_totals() == {
            (second, agent, "version_mismatch"): 1, (first, agent, "epoch_stale"): 1, (second, agent, "epoch_stale"): 1,
        }
        assert [store.rows(artifact).version for artifact in (first, second)] == [1, 1]
        assert isinstance(registry.commit_all(agent, writes, epoch_claim=EpochClaim(new)), MultiCommitResult)


# --- a tenant without a number ------------------------------------------------------------


@_EACH_CALL
def test_a_tenant_without_a_number_takes_no_commit_that_names_or_needs_one(store: races.RaceStore, call: str) -> None:
    """No comparison can say yes to a row that is missing, so the store raises,
    and with none of the epoch's own reasons. A commit that neither names nor
    needs one never looks at the row."""
    artifact, agent = _held_file(store)
    with store.registry() as registry:
        old = registry.coordinator_epoch
        with store.owner() as conn:
            conn.execute(f"DELETE FROM {store.roles.schema}.coordinator_epochs")
        before = store.everything()
        for claim in (EpochClaim(old), EpochClaim(None, required=True), EpochClaim("no number")):
            with pytest.raises(PostgresBindingError, match="its row was removed"):
                _Commit(call, artifact, agent, claim)(None, registry)
        assert store.everything() == before
        assert _Commit(call, artifact, agent)(None, registry) == 2


# --- an advance and a commit at once ------------------------------------------------------

# Each commit as its owner's statement, "{epoch}" standing for what it names and needs.
_STATEMENTS = {
    "commit_cas": "SELECT outcome FROM {sch}.commit_cas(%s, %s, %s, 1, 'new', 'token', NULL, {epoch})",
    "commit_cas_if_basis": "SELECT outcome FROM {sch}.commit_cas_if_basis("
    "%s, %s, %s, 1, 'new', 'token', NULL, '{{}}', '{{}}', {epoch})",
    "commit_all": "SELECT outcome FROM {sch}.commit_all(%s, %s, ARRAY[%s], ARRAY[1]::bigint[], ARRAY['new'], "
    "ARRAY[NULL]::bigint[], ARRAY['token'], ARRAY[false], {epoch})",
    "commit_held": "SELECT outcome FROM {sch}.commit_held(%s, %s, %s, %s, 1, 'new', NULL, 'token', {epoch})",
}


def _as_sql(store: races.RaceStore, commit: _Commit, epoch: str) -> races.Hold:
    """The commit as a statement, for a transaction that stays open."""
    artifact, agent = commit.artifact.hex, commit.agent.hex
    keys = {"commit_all": (agent, artifact), "commit_held": (artifact, agent, agent)}
    statement = _STATEMENTS[commit.call].format(sch=store.roles.schema, epoch=epoch)
    return races.Hold(statement, (races.TENANT, *keys.get(commit.call, (artifact, agent))))


def _open_advance(store: races.RaceStore) -> races.Hold:
    return races.Hold(f"SELECT {store.roles.schema}.advance_epoch(%s, 'in flight')", (races.TENANT,))


def _number(store: races.RaceStore) -> str:
    """The store's number. The first bind of a tenant writes it."""
    with store.registry() as registry:
        return registry.coordinator_epoch


@_EACH_CALL
def test_a_commit_behind_an_advance_in_flight_waits_and_is_refused(store: races.RaceStore, call: str) -> None:
    """It passed every other check before the advance committed."""
    artifact, agent = _held_file(store)
    old = _number(store)
    (answer,) = races.race_behind(
        store, _open_advance(store), [_Commit(call, artifact, agent, EpochClaim(old, required=True))]
    )
    assert answer.value == _Refused("epoch_stale", old, _number(store))
    assert store.rows(artifact).version == 1


@_EACH_CALL
def test_an_advance_behind_a_commit_in_flight_waits_and_comes_after_it(store: races.RaceStore, call: str) -> None:
    artifact, agent = _held_file(store)
    old = _number(store)
    in_flight = _as_sql(store, _Commit(call, artifact, agent), f"'{old}', true")
    (answer,) = races.race_behind(store, in_flight, [_Advance()])
    assert int(answer.value) > int(old)
    landed = store.rows(artifact)
    assert (landed.version, landed.content_hash) == (2, "new")


def test_an_advance_of_an_upgraded_store_waits_for_a_commit_too(store: races.RaceStore) -> None:
    """The script keeps the name and the parameters of the advance, so its new
    body has to replace the one an earlier version left."""
    roles = store.roles
    roles.run(
        f"DROP SCHEMA {roles.schema} CASCADE", f"SET ROLE {roles.owner_role}",
        _kept_script(4, roles.schema, roles.app_role), render_upgrade_sql(roles.schema, roles.app_role),
    )
    test_an_advance_behind_a_commit_in_flight_waits_and_comes_after_it(store, "commit_cas")


@_EACH_CALL
def test_a_commit_that_names_none_does_not_wait_for_an_advance(store: races.RaceStore, call: str) -> None:
    """One that names a number gives up after the store's own lock timeout, and
    nothing of it landed."""
    artifact, agent = _held_file(store)
    old = _number(store)
    with store.registry(lock_timeout_ms=300, statement_timeout_ms=2000) as registry:
        with store.owner(autocommit=False) as advancing:
            advancing.execute(*_open_advance(store))
            before = store.everything()
            named = _Commit(call, artifact, agent, EpochClaim(old))(None, registry)
            assert isinstance(named, _Refused) and named.reason not in ("epoch_stale", "commit_version_moved")
            assert store.everything() == before
            assert _Commit(call, artifact, agent)(None, registry) == 2


def test_an_advance_of_another_tenant_is_not_waited_for(store: races.RaceStore) -> None:
    artifact, agent = _held_file(store)
    old = _number(store)
    with store.registry(lock_timeout_ms=300, statement_timeout_ms=2000) as registry:
        with store.owner(autocommit=False) as advancing:
            sch = store.roles.schema
            advancing.execute(f"SELECT {sch}.start_epoch('another')")
            advancing.execute(f"SELECT {sch}.advance_epoch('another', 'in flight')")
            assert _Commit("commit_cas", artifact, agent, EpochClaim(old))(None, registry) == 2


_BODIES = {
    "commit_cas": ("decide_commit_cas", 4), "commit_cas_if_basis": ("decide_commit_cas", 4),
    "commit_all": ("commit_all", 8), "commit_held": ("commit_held", 4),
}


@_EACH_CALL
def test_a_store_without_the_check_lands_what_it_refuses(store: races.RaceStore, call: str) -> None:
    """So nothing but the check refuses it."""
    artifact, agent = _held_file(store)
    commit = _Commit(call, artifact, agent, EpochClaim(_number(store), required=True))
    function, indent = _BODIES[call]
    with store.registry() as registry:
        registry.advance_epoch("a drill")
        assert commit(None, registry).reason == "epoch_stale"
        races.weaken_epoch_check(store, function, indent)
        assert commit(None, registry) == 2


# --- a member that must be new ------------------------------------------------------------


def _first_read(store: races.RaceStore) -> tuple[UUID, UUID]:
    """A path registered without content, and an agent that reads it."""
    reader = uuid4()
    with store.registry() as registry:
        artifact = registry.resolve_or_register("new.md", "")
        registry.set_agent_state(artifact, reader, MESIState.SHARED, trigger="first_read", tick=1)
    return artifact, reader


@dataclass(frozen=True)
class _MustBeNew:
    """A batch whose one file must have no recorded content."""

    artifact: UUID
    agent: UUID

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> int | _Refused:
        ctx.delay()
        entry = CommitAllEntry(1, "the batch's", must_be_new=True)
        return _told(registry.commit_all(self.agent, {self.artifact: entry}), self.artifact)


@dataclass(frozen=True)
class _RecordsFirstContent:
    artifact: UUID
    reader: UUID

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> bool:
        ctx.delay()
        return registry.record_first_content(self.artifact, reader=self.reader, content_hash="the reader's")


def test_a_member_that_must_be_new_sees_the_content_another_coordinator_records(store: races.RaceStore) -> None:
    """Recorded at the same version, while the batch waits for the row."""
    artifact, reader = _first_read(store)
    recording = races.Hold(
        f"SELECT {store.roles.schema}.record_first_content(%s, %s, %s, %s)",
        (races.TENANT, artifact.hex, reader.hex, "the reader's"),
    )
    (answer,) = races.race_behind(store, recording, [_MustBeNew(artifact, uuid4())])
    assert answer.value == _Refused("version_mismatch")
    assert (store.rows(artifact).version, store.rows(artifact).content_hash) == (1, "the reader's")


def test_first_content_is_not_recorded_over_a_batch_that_lands_it_new(store: races.RaceStore) -> None:
    artifact, reader = _first_read(store)
    landing = races.Hold(
        f"SELECT outcome FROM {store.roles.schema}.commit_all(%s, %s, ARRAY[%s], ARRAY[1]::bigint[], "
        "ARRAY['the batch''s'], ARRAY[NULL]::bigint[], ARRAY['token'], ARRAY[true], NULL, false)",
        (races.TENANT, uuid4().hex, artifact.hex),
    )
    (answer,) = races.race_behind(store, landing, [_RecordsFirstContent(artifact, reader)])
    assert answer.value is False
    assert (store.rows(artifact).version, store.rows(artifact).content_hash) == (2, "the batch's")


# --- a restore registers ------------------------------------------------------------------


class _Restore:
    """A checkpoint of one file, and one coordinator that restores it."""

    def __init__(self, registry: PostgresArtifactRegistry) -> None:
        self.registry, self.controller = registry, uuid4()
        self.service = CoordinatorService(registry)
        self.artifact = self.service.register_artifact(name="plan.md", content="before").id
        member = CheckpointMember(
            member_path="plan.md", artifact_id=None, native_token="v1", fingerprint="restored", captured_at=1.0
        )
        self.checkpoint = self.service.create_workspace_checkpoint(
            name="before", owner=uuid4(), members=[member], window_min=1.0, window_max=1.0
        ).checkpoint_id

    def register(self, token: str | None) -> dict[str, int] | _Refused:
        writes = [WorkspaceRestoreWrite(member_path="plan.md", fingerprint="restored")]
        try:
            return dict(self.service.register_workspace_restore(
                checkpoint_id=self.checkpoint, controller=self.controller, writes=writes,
                epoch_claim=EpochClaim(token, required=True),
            ).versions)
        except EpochRefused as refused:
            return _Refused(refused.reason, refused.named_epoch, refused.store_epoch)

    @property
    def is_claimed(self) -> bool:
        return self.registry.get_checkpoint(self.checkpoint).registered_by is not None


def test_a_restore_from_before_an_advance_registers_nothing(store: races.RaceStore) -> None:
    """The advance is another coordinator's, so this one has not read it."""
    with store.registry() as registry, store.registry("another") as another:
        restore = _Restore(registry)
        old = registry.current_epoch()
        new = another.advance_epoch("a drill")
        assert registry.coordinator_epoch == old
        assert restore.register(old) == _Refused("epoch_stale", old, new)
        assert restore.register(None) == _Refused("epoch_required", None, new)
        assert (restore.is_claimed, store.rows(restore.artifact).version) == (False, 1)
        assert restore.register(registry.current_epoch()) == {"plan.md": 2}


def test_the_stores_commit_refuses_a_restore_that_an_advance_overtakes(store: races.RaceStore) -> None:
    """After the first look, so the checkpoint is claimed by then."""
    with store.registry() as registry, store.registry("another") as another:
        restore = _Restore(registry)
        old = registry.current_epoch()
        claim, advanced = registry.claim_checkpoint_registration, []

        def claim_then_advance(*args: Any) -> Any:
            claimed = claim(*args)
            advanced.append(another.advance_epoch("a drill"))
            return claimed

        registry.claim_checkpoint_registration = claim_then_advance
        refused = restore.register(old)
        registry.claim_checkpoint_registration = claim
        assert refused == _Refused("epoch_stale", old, *advanced)
        assert (restore.is_claimed, store.rows(restore.artifact).version) == (True, 1)
        assert restore.register(registry.current_epoch()) == {"plan.md": 2}
