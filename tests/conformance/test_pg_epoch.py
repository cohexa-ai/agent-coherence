# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The coordinator epoch on a real Postgres store, through its binding.

The scripted tests in ``tests/coordinator/test_postgres_registry.py`` pin what
the binding sends and what it makes of an answer. These run the store's own
functions as the coordinator's login role: an advance raises the number, two
at once give two, a connection sees it when it is committed and not before,
and a store that went back is told from one that only restarted.

The tests need ``CCS_TEST_PG_DSN`` and the ``coherent-row`` extra.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.adapters.claude_code.backend_pin import BackendPin, write_pin
from ccs.cli import coherence_coordinator
from ccs.coordinator.postgres import _epoch
from ccs.coordinator.postgres._wire import AdvanceStillBehind
from ccs.coordinator.postgres.registry import (
    PostgresArtifactRegistry,
    PostgresBindingError,
    PostgresRegistryConfig,
)
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import CasRetryable
from ccs.core.states import MESIState
from ccs.testing.process_harness import ContenderSpec
from tests.conformance import _pg_races as races
from tests.workspace_pin_helpers import pin_for

pytestmark = pytest.mark.real_substrate

_GUIDE = Path(__file__).parents[2] / "docs" / "guide.md"
# The guide's statement after a restore, under the schema name it uses.
_ADVANCE_EVERY_TENANT = "SELECT tenant_id, ccs.advance_epoch(tenant_id, 'restored from a dump') FROM ccs.coordinator_epochs"


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


@dataclass(frozen=True)
class _Advance:
    """An advance made by a contender's own registry."""

    reason: str

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> str:
        ctx.delay()
        return registry.advance_epoch(self.reason)


def _epoch_a_registry_binds_with(_ctx: Any, registry: PostgresArtifactRegistry) -> str:
    return registry.coordinator_epoch


def _ask(store: races.RaceStore, query: str, *params: object) -> list[tuple[Any, ...]]:
    """An owner's query, ``{sch}`` standing for the schema."""
    with store.owner() as conn:
        return conn.execute(query.format(sch=store.roles.schema), params).fetchall()


def _set_epoch(store: races.RaceStore, epoch: int) -> None:
    """Put the number back, as restoring an earlier copy of the store does."""
    with store.owner() as conn:
        conn.execute(f"UPDATE {store.roles.schema}.coordinator_epochs SET epoch = %s", (epoch,))


def _clock(store: races.RaceStore) -> int:
    ((seconds,),) = _ask(store, "SELECT floor(extract(epoch FROM clock_timestamp()))::bigint")
    return seconds


def _until_the_clock_passes(store: races.RaceStore, second: int) -> None:
    deadline = time.monotonic() + 10
    while _clock(store) <= second:
        assert time.monotonic() < deadline, "the store's clock stands still"
        time.sleep(0.05)


def test_the_first_bind_starts_the_epoch_at_the_stores_clock(store: races.RaceStore) -> None:
    before = _clock(store)
    with store.registry() as registry:
        assert before <= int(registry.coordinator_epoch) <= _clock(store)
    assert _ask(store, "SELECT count(*) FROM {sch}.epoch_advances") == [(0,)]


def test_two_first_binds_at_once_start_one_epoch(store: races.RaceStore) -> None:
    """Both wait for a third writer's row and answer its number: neither
    writes one of its own, and neither fails."""
    first = races.Hold(
        f"INSERT INTO {store.roles.schema}.coordinator_epochs (tenant_id, epoch) VALUES (%s, %s)", (races.TENANT, 7)
    )
    answers = races.race_behind(store, first, [_epoch_a_registry_binds_with] * 2)
    assert [answer.value for answer in answers] == ["7", "7"] and len({answer.pid for answer in answers}) == 2
    assert _ask(store, "SELECT epoch FROM {sch}.coordinator_epochs") == [(7,)]


def test_an_advance_changes_nothing_but_the_number_and_its_record(store: races.RaceStore) -> None:
    """A write grant and a session outlive it, and the grant's holder still
    commits."""
    holder = uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [holder])
    with store.registry() as registry:
        _session_epoch(registry, artifact)
        before = store.everything()
        registry.advance_epoch("a drill")
        after = store.everything()
        assert before["session_pins"] and before["agent_states"]
        assert {table for table in after if after[table] != before[table]} == {"coordinator_epochs", "epoch_advances"}
        committed, _ = CoordinatorService(registry).commit(agent_id=holder, artifact_id=artifact, content="new")
    assert committed.version == 2


@pytest.mark.parametrize("reason", [" \t\n", "x" * 501], ids=["blank", "501-characters"])
def test_the_store_refuses_a_bad_reason_and_keeps_the_number(store: races.RaceStore, reason: str) -> None:
    """From SQL, where the registry's own check does not run."""
    from psycopg.errors import CheckViolation  # noqa: PLC0415 - the live half needs the extra

    with store.registry() as registry:
        known = registry.coordinator_epoch
        with store.owner() as conn, pytest.raises(CheckViolation):
            conn.execute(f"SELECT {store.roles.schema}.advance_epoch(%s, %s)", (races.TENANT, reason))
        assert registry.current_epoch() == known
    assert _ask(store, "SELECT count(*) FROM {sch}.epoch_advances") == [(0,)]


def test_every_advance_raises_the_epoch_and_leaves_its_record(store: races.RaceStore) -> None:
    """Several within a second still rise, one at a time."""
    before = _clock(store)
    with store.registry() as registry:
        first = int(registry.coordinator_epoch)
        answered = [registry.advance_epoch(f"reason {place}") for place in range(5)]
        assert registry.coordinator_epoch == registry.current_epoch() == answered[-1]
    numbers = [int(answer) for answer in answered]
    assert numbers == sorted(set(numbers)) and numbers[0] > first
    recorded = _ask(
        store, "SELECT epoch, reason, advanced_by, advanced_at BETWEEN %s AND %s FROM {sch}.epoch_advances "
        "WHERE tenant_id = %s ORDER BY epoch", before, _clock(store), races.TENANT
    )
    # The coordinator's own login, not the owner the function runs as.
    assert recorded == [(number, f"reason {place}", store.roles.app_role, True) for place, number in enumerate(numbers)]


def test_two_advances_at_once_give_two_numbers(store: races.RaceStore) -> None:
    with store.registry() as registry:
        first = int(registry.coordinator_epoch)
    row = races.Hold(
        f"SELECT 1 FROM {store.roles.schema}.coordinator_epochs WHERE tenant_id = %s FOR UPDATE", (races.TENANT,)
    )
    answers = races.race_behind(store, row, [_Advance("one"), _Advance("two")])
    numbers = {int(answer.value) for answer in answers}
    assert len({answer.pid for answer in answers}) == len(numbers) == 2 and min(numbers) > first
    recorded = _ask(store, "SELECT epoch FROM {sch}.epoch_advances")
    assert {epoch for (epoch,) in recorded} == numbers
    assert _ask(store, "SELECT epoch FROM {sch}.coordinator_epochs WHERE tenant_id = %s", races.TENANT) == [
        (max(numbers),)
    ]


def test_an_advance_is_seen_when_it_commits_and_no_read_waits_for_it(store: races.RaceStore) -> None:
    """While one is in flight, a read, a new bind and a session's capture all
    answer the last committed number, under a wait too short to outlast it."""
    artifact = store.seed()
    with store.registry(lock_timeout_ms=500, statement_timeout_ms=1000) as registry:
        first = registry.coordinator_epoch
        with store.owner(autocommit=False) as advancing:
            ((advanced,),) = advancing.execute(
                f"SELECT {store.roles.schema}.advance_epoch(%s, 'in flight')", (races.TENANT,)
            ).fetchall()
            assert registry.current_epoch() == first
            with store.registry(lock_timeout_ms=500, statement_timeout_ms=1000) as newcomer:
                assert newcomer.coordinator_epoch == first
            assert _session_epoch(registry, artifact) == first
            advancing.commit()
        assert registry.coordinator_epoch == first, "the property asks the store nothing"
        assert registry.current_epoch() == str(advanced) != first


def _move_everything(store: races.RaceStore, artifact: UUID, writer: UUID) -> None:
    """Another coordinator advances the epoch and then commits the artifact."""
    with store.registry() as other:
        other.advance_epoch("while a read runs")
        CoordinatorService(other).commit(agent_id=writer, artifact_id=artifact, content="new")


def test_a_row_carries_the_epoch_of_its_own_moment(store: races.RaceStore, monkeypatch: pytest.MonkeyPatch) -> None:
    """The statement as shipped, made to wait between the row and the number.
    An advance and a commit land while it waits, and it answers the old version
    with the old number."""
    writer, name, turn = uuid4(), f"epoch_{uuid4().hex[:12]}", "SELECT pg_advisory_xact_lock(88)"
    artifact = store.seed(MESIState.EXCLUSIVE, [writer])
    shipped = _epoch._SQL_ARTIFACT_WITH_EPOCH  # noqa: SLF001 - the statement under test
    slowed = shipped.replace("version, ", "version || left(pg_advisory_xact_lock(88)::text, 0) AS version, ")
    assert slowed != shipped and slowed.index("pg_advisory") < slowed.index("current_epoch")
    with store.registry(name) as registry, ThreadPoolExecutor(1) as pool, store.owner(autocommit=False) as holder:
        before = registry.get_artifact_generation_and_epoch(artifact)
        holder.execute(turn)
        monkeypatch.setattr(_epoch, "_SQL_ARTIFACT_WITH_EPOCH", slowed)
        reading = pool.submit(registry.get_artifact_generation_and_epoch, artifact)
        races.require_waiting_behind(store, holder, [name], reading)
        _move_everything(store, artifact, writer)
        holder.commit()
        row, generation, epoch = reading.result()
        assert (int(row.version), generation, epoch) == (before[0].version, before[1], before[2])
        monkeypatch.undo()
        moved, _, advanced = registry.get_artifact_generation_and_epoch(artifact)
        assert moved.version == before[0].version + 1 and int(advanced) > int(epoch)


def test_two_calls_in_its_place_give_the_old_version_the_new_epoch(store: races.RaceStore) -> None:
    """The control for the one statement: what it is there to prevent."""
    writer = uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [writer])
    with store.registry() as registry:
        known = registry.coordinator_epoch
        row, _ = registry.get_artifact_and_generation(artifact)
        _move_everything(store, artifact, writer)
        assert (row.version, int(registry.current_epoch()) > int(known)) == (1, True)


def test_a_row_reads_the_epoch_another_registry_advanced(store: races.RaceStore) -> None:
    artifact = store.seed()
    with store.registry() as serving, store.registry() as other:
        advanced = other.advance_epoch("from elsewhere")
        assert serving.coordinator_epoch != advanced
        row, generation, epoch = serving.get_artifact_generation_and_epoch(artifact)
        assert (row, generation) == serving.get_artifact_and_generation(artifact)
        assert epoch == serving.coordinator_epoch == advanced
        assert serving.get_artifact_generation_and_epoch(uuid4()) is None


def test_the_one_statement_rests_on_these_two_settings_of_the_store(store: races.RaceStore) -> None:
    """A function that is not STABLE would read a snapshot of its own, and a
    looser isolation than READ COMMITTED does not exist: the store is asked."""
    volatility = _ask(store, "SELECT provolatile FROM pg_proc WHERE oid = '{sch}.current_epoch(text)'::regprocedure")
    assert volatility == [("s",)]
    with store.registry() as registry:
        isolation = registry._read("SELECT current_setting('transaction_isolation') WHERE %s <> ''")  # noqa: SLF001
    assert isolation == [("read committed",)]


def _session_epoch(registry: PostgresArtifactRegistry, artifact: Any) -> str:
    return CoordinatorService(registry).begin_session(read_set=[artifact], owner=uuid4()).coordinator_epoch


def test_a_session_carries_an_epoch_another_registry_advanced(store: races.RaceStore) -> None:
    artifact = store.seed()
    with store.registry() as serving, store.registry() as other:
        advanced = other.advance_epoch("from elsewhere")
        assert serving.coordinator_epoch != advanced
        assert _session_epoch(serving, artifact) == serving.coordinator_epoch == advanced


def test_a_reconnect_and_a_new_process_keep_the_epoch(store: races.RaceStore) -> None:
    name = f"epoch_{uuid4().hex[:12]}"
    with store.registry(name) as registry:
        advanced = registry.advance_epoch("before the restarts")
        ended = _ask(
            store, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = %s", name
        )
        assert ended == [(True,)]
        with pytest.raises(CasRetryable):
            registry.current_epoch()
        assert registry.current_epoch() == registry.coordinator_epoch == advanced
    (restarted,) = races.run([ContenderSpec(races.contend, (store.opener(), _epoch_a_registry_binds_with))])
    assert restarted.value == advanced


def test_a_store_that_lost_its_epoch_is_refused_and_a_fresh_bind_starts_it_again(store: races.RaceStore) -> None:
    with store.registry() as registry:
        known = registry.coordinator_epoch
        artifact = store.seed()
        _ask(store, "DELETE FROM {sch}.coordinator_epochs WHERE tenant_id = %s RETURNING 1", races.TENANT)
        for call in (
            registry.current_epoch,
            lambda: registry.advance_epoch("no row"),
            lambda: registry.get_artifact_generation_and_epoch(artifact),
        ):
            with pytest.raises(PostgresBindingError, match="holds no coordinator epoch"):
                call()
        assert registry.coordinator_epoch == known
        assert _ask(store, "SELECT count(*) FROM {sch}.epoch_advances") == [(0,)]
    with store.registry() as fresh:
        assert int(fresh.coordinator_epoch) >= int(known)


def test_a_store_put_back_is_refused_until_it_is_advanced(store: races.RaceStore) -> None:
    """The registry that saw the higher number tells, whichever call reads it.
    One that starts on the store holds nothing to compare with."""
    artifact = store.seed()
    with store.registry() as registry:
        known = registry.advance_epoch("before the copy came back")
        _set_epoch(store, int(known) - 1000)
        for call in (
            registry.current_epoch,
            lambda: _session_epoch(registry, artifact),
            lambda: registry.get_artifact_generation_and_epoch(artifact),
        ):
            with pytest.raises(PostgresBindingError, match="went back to an earlier state"):
                call()
        with store.registry() as fresh:
            assert int(fresh.coordinator_epoch) == int(known) - 1000
            _until_the_clock_passes(store, int(known))
            advanced = fresh.advance_epoch("after the restore")
        assert registry.current_epoch() == advanced


def test_one_advance_after_a_restore_is_above_every_number_given_out_since(store: races.RaceStore) -> None:
    """Advanced by the statement the guide gives, run as the owner."""
    assert _ADVANCE_EVERY_TENANT in _GUIDE.read_text(encoding="utf-8")
    with store.registry() as registry:
        copied = int(registry.coordinator_epoch)
        given_out = []
        for reason in ("first", "second"):
            _until_the_clock_passes(store, max([copied, *given_out]))
            given_out.append(int(registry.advance_epoch(reason)))
    _set_epoch(store, copied)
    _until_the_clock_passes(store, given_out[-1])
    with store.owner() as conn:
        conn.execute(f"SET ROLE {store.roles.owner_role}")
        advanced = conn.execute(_ADVANCE_EVERY_TENANT.replace("ccs.", f"{store.roles.schema}.")).fetchall()
    with store.registry() as restored:
        assert advanced == [(races.TENANT, int(restored.coordinator_epoch))]
        assert int(restored.coordinator_epoch) > max(given_out)


def test_a_burst_of_advances_outruns_the_clock_so_one_after_a_restore_can_fall_short(
    store: races.RaceStore,
) -> None:
    """The stated limit: a number given out faster than one a second is ahead
    of the clock, which is all a restored store has to start from."""
    with store.registry() as registry:
        copied = int(registry.coordinator_epoch)
        for place in range(60):
            last = int(registry.advance_epoch(f"burst {place}"))
        if last <= _clock(store) + 5:
            pytest.fail("cannot tell: sixty advances took about a minute, so they never outran the clock")
        _set_epoch(store, copied)
        _ask(store, "DELETE FROM {sch}.epoch_advances RETURNING 1")
        with store.registry() as restored:
            fresh = int(restored.advance_epoch("after the restore"))
            assert copied < fresh < last
        # The registry that read the higher number is told its advance was
        # made, though the store is still below that number.
        with pytest.raises(AdvanceStillBehind, match=r"the advance to \d+ was made and recorded") as refused:
            registry.advance_epoch("again")
        ((kept,),) = _ask(store, "SELECT epoch FROM {sch}.epoch_advances WHERE reason = 'again'")
        assert fresh < kept < last and f"the advance to {kept} was" in str(refused.value)


# --- the operator's command ---------------------------------------------------


def _registry_for(store: races.RaceStore, tenant: str) -> PostgresArtifactRegistry:
    config = PostgresRegistryConfig(
        dsn=store.roles.url(), schema=store.roles.schema, tenant=tenant, require_app_role=True
    )
    return PostgresArtifactRegistry(config)


def _pinned_workspace(store: races.RaceStore, root: Path) -> BackendPin:
    """A workspace a coordinator has served from ``store``: its pin on disk,
    and its tenant's number in the store."""
    pin = pin_for(root)
    registry = _registry_for(store, pin.tenant)
    pin = pin_for(root, tenant=pin.tenant, store=registry.store_incarnation)
    registry.close()
    write_pin(root, pin)
    return pin


def _advance_command(monkeypatch: pytest.MonkeyPatch, store: races.RaceStore, root: Path) -> int:
    """The command as an operator runs it, with ``store`` in its environment."""
    monkeypatch.setenv("CCS_REGISTRY_URL", store.roles.url())
    monkeypatch.setenv("CCS_REGISTRY_SCHEMA", store.roles.schema)
    return coherence_coordinator.main(["--root", str(root), "--advance-epoch", "--reason", "put back from a dump"])


def test_the_command_advances_the_pinned_tenant_while_its_coordinator_serves(
    store: races.RaceStore, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pin = _pinned_workspace(store, tmp_path)
    serving = _registry_for(store, pin.tenant)
    with store.registry() as bystander:
        try:
            before, other = serving.coordinator_epoch, bystander.coordinator_epoch
            _until_the_clock_passes(store, int(before))
            assert _advance_command(monkeypatch, store, tmp_path) == 0
            after = serving.current_epoch()
        finally:
            serving.close()
        assert bystander.current_epoch() == other, "another workspace's number moved"
    out, err = capsys.readouterr()
    assert int(after) > int(before)
    assert f"from {before} to {after}" in out
    ((database,),) = _ask(store, "SELECT current_database()::text")
    from psycopg.conninfo import conninfo_to_dict  # noqa: PLC0415 - the live half needs the extra

    where = conninfo_to_dict(store.roles.url())
    server = f"{where['host']}:{where.get('port', 5432)}"
    assert f"server {server}, database {database}, schema {store.roles.schema}, login {store.roles.app_role}, store clock " in out
    assert err == ""
    assert _ask(store, "SELECT tenant_id, epoch, reason, advanced_by FROM {sch}.epoch_advances") == [
        (pin.tenant, int(after), "put back from a dump", store.roles.app_role)
    ]


def test_the_command_advances_nothing_in_a_store_the_workspace_is_not_pinned_to(
    store: races.RaceStore, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pin = _pinned_workspace(store, tmp_path)
    ((before,),) = _ask(store, "SELECT epoch FROM {sch}.coordinator_epochs WHERE tenant_id = %s", pin.tenant)
    with races.race_store() as another:
        assert _advance_command(monkeypatch, another, tmp_path) == 2
        assert _ask(another, "SELECT count(*) FROM {sch}.epoch_advances") == [(0,)]
    assert "not advanced" in capsys.readouterr().err
    assert _ask(store, "SELECT count(*) FROM {sch}.epoch_advances") == [(0,)]
    assert _ask(store, "SELECT epoch FROM {sch}.coordinator_epochs WHERE tenant_id = %s", pin.tenant) == [(before,)]


def test_a_command_held_up_by_an_open_advance_says_so_and_its_query_names_the_holder(
    store: races.RaceStore, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pin = _pinned_workspace(store, tmp_path)
    with store.owner(autocommit=False) as advancing:
        advancing.execute(f"SELECT {store.roles.schema}.advance_epoch(%s, 'left open')", (pin.tenant,))
        assert _advance_command(monkeypatch, store, tmp_path) == 2
        out, err = capsys.readouterr()
        with store.owner() as administrator:
            holders = administrator.execute(err.splitlines()[-1]).fetchall()
        assert [pid for pid, *_ in holders] == [advancing.info.backend_pid]
        advancing.rollback()
        with store.owner() as administrator:
            assert administrator.execute(err.splitlines()[-1]).fetchall() == []
    assert out == ""
    assert "not advanced" in err
    assert _ask(store, "SELECT count(*) FROM {sch}.epoch_advances") == [(0,)]


def test_an_advance_waits_for_its_commit_to_be_durable_whatever_the_session_asks(store: races.RaceStore) -> None:
    with store.registry():
        pass
    with store.owner() as conn:
        conn.execute("SET synchronous_commit = off")
        with conn.transaction():
            conn.execute(f"SELECT {store.roles.schema}.advance_epoch(%s, 'durable')", (races.TENANT,))
            assert conn.execute("SELECT current_setting('synchronous_commit')").fetchone() == ("on",)
        assert conn.execute("SELECT current_setting('synchronous_commit')").fetchone() == ("off",)
