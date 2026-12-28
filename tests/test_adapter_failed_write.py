# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What every agent reads after a write raised.

A write takes the readers' grants away first and signals them last. When a step
in between raises, or a signal does, the signals are lost, and the next write
signals only agents that still hold a grant.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.adapters.base import CoherenceAdapterCore
from ccs.adapters.ccsstore import CCSStore
from ccs.adapters.langgraph import LangGraphAdapter
from ccs.coordinator.service import CrashRecoveryConfig
from ccs.core.exceptions import CommitNotAllowed

AGENTS = ("writer", "reader", "other")
UNENCODABLE = "text with a lone surrogate \ud800"
KEEPS_A_COPY = ["lazy", "lease", "access_count", "eager", "broadcast"]


class _LogDown(RuntimeError):
    pass


@dataclass(frozen=True)
class _Fault:
    """The log entry a callback raises on: its event and the agent it names."""

    log: str
    event: str
    agent: str

    def matches(self, entry: dict[str, Any]) -> bool:
        event = entry["trigger"] if self.log == "state_log" else entry["source"]
        return (event, entry["agent_name"]) == (self.event, self.agent)


class _RaisesOnce:
    """A log callback that raises ``error`` on the fault's entry, once armed."""

    def __init__(self, fault: _Fault, error: BaseException) -> None:
        self._fault, self._error, self.armed = fault, error, False

    def __call__(self, entry: dict[str, Any]) -> None:
        if self.armed and self._fault.matches(entry):
            self.armed = False
            raise self._error


def _shared_item(**overrides: Any) -> tuple[CoherenceAdapterCore, UUID]:
    """A core whose three agents have all read one item."""
    core = CoherenceAdapterCore(instance_id=str(uuid4()), **overrides)
    for name in AGENTS:
        core.register_agent(name)
    item = core.register_artifact(name="plan.md", content="old").id
    for name in AGENTS:
        _read(core, item, name, tick=1)
    return core, item


def _read(core: CoherenceAdapterCore, item: UUID, agent: str, *, tick: int) -> str:
    return core.read(agent_name=agent, artifact_id=item, now_tick=tick).content


def _write(core: CoherenceAdapterCore, item: UUID, content: str, *, tick: int, verb: str = "write") -> None:
    if verb == "write":
        core.write(agent_name="writer", artifact_id=item, content=content, now_tick=tick)
    else:
        core.write_cas(
            agent_name="writer", artifact_id=item, make_content=lambda _entry: (content, None), now_tick=tick
        )


def _assert_all_read_the_registry(core: CoherenceAdapterCore, item: UUID, *, tick: int) -> None:
    current = core.registry.get_content(item)
    assert {name: _read(core, item, name, tick=tick) for name in AGENTS} == dict.fromkeys(AGENTS, current)


FAULTS = {
    "write-the-readers-grant-is-taken": ("write", _Fault("state_log", "write", "reader")),
    "write-the-last-readers-grant-is-taken": ("write", _Fault("state_log", "write", "other")),
    "write-the-writer-gets-the-grant": ("write", _Fault("state_log", "write", "writer")),
    "write-the-write-lands": ("write", _Fault("state_log", "commit", "writer")),
    "write-the-write-is-audited": ("write", _Fault("content_audit_log", "write", "writer")),
    "write-the-reader-is-signalled": ("write", _Fault("state_log", "invalidate", "reader")),
    "write_cas-the-readers-grant-is-taken": ("write_cas", _Fault("state_log", "commit_cas", "reader")),
    "write_cas-the-write-lands": ("write_cas", _Fault("state_log", "commit_cas", "writer")),
    "write_cas-the-write-is-audited": ("write_cas", _Fault("content_audit_log", "write_cas", "writer")),
    "write_cas-the-reader-is-signalled": ("write_cas", _Fault("state_log", "invalidate", "reader")),
}


def _fail_a_write(strategy: str, verb: str, fault: _Fault, error: BaseException) -> tuple[CoherenceAdapterCore, UUID]:
    """One write whose ``fault`` entry raises; the caller gets that very error."""
    log = _RaisesOnce(fault, error)
    core, item = _shared_item(strategy_name=strategy, **{fault.log: log})
    log.armed = True
    with pytest.raises(type(error)) as caught:
        _write(core, item, "interrupted", tick=2, verb=verb)
    assert caught.value is error
    return core, item


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize(("verb", "fault"), FAULTS.values(), ids=FAULTS.keys())
class TestALogRaisedDuringAWrite:
    def test_every_agent_reads_what_the_registry_holds(self, strategy: str, verb: str, fault: _Fault) -> None:
        core, item = _fail_a_write(strategy, verb, fault, _LogDown())

        _assert_all_read_the_registry(core, item, tick=3)

    def test_every_agent_reads_the_next_write(self, strategy: str, verb: str, fault: _Fault) -> None:
        core, item = _fail_a_write(strategy, verb, fault, _LogDown())
        _write(core, item, "new", tick=3)

        assert core.registry.get_content(item) == "new"
        _assert_all_read_the_registry(core, item, tick=4)


@pytest.mark.parametrize("strategy", ["eager", "broadcast"])
@pytest.mark.parametrize("verb", ["write", "write_cas"])
def test_a_copy_whose_broadcast_raised_part_way_is_fetched_again(strategy: str, verb: str) -> None:
    """The reader's copy is in place before its audit entry, its grant only after."""
    core, item = _fail_a_write(strategy, verb, _Fault("content_audit_log", "broadcast", "reader"), _LogDown())

    assert not core.runtime("reader").cache.has_valid(item)
    _assert_all_read_the_registry(core, item, tick=3)


@pytest.mark.parametrize("strategy", ["eager", "broadcast"])
def test_an_agent_that_never_read_the_item_drops_a_broadcast_that_raised(strategy: str) -> None:
    """With no reader to signal, the coordinator has no state for this agent."""
    log = _RaisesOnce(_Fault("content_audit_log", "broadcast", "newcomer"), _LogDown())
    core = CoherenceAdapterCore(instance_id=str(uuid4()), strategy_name=strategy, content_audit_log=log)
    for name in ("writer", "newcomer"):
        core.register_agent(name)
    item = core.register_artifact(name="plan.md", content="old").id
    _read(core, item, "writer", tick=1)
    log.armed = True
    with pytest.raises(_LogDown):
        _write(core, item, "new", tick=2)

    assert core.registry.get_agent_state(item, core.agent_id_for("newcomer")) is None
    assert not core.runtime("newcomer").cache.has_valid(item)


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize("verb", ["write", "write_cas"])
def test_every_agent_reads_the_write_after_one_that_could_not_be_encoded(strategy: str, verb: str) -> None:
    core, item = _shared_item(strategy_name=strategy)
    with pytest.raises(UnicodeEncodeError):
        _write(core, item, UNENCODABLE, tick=2, verb=verb)
    _write(core, item, "new", tick=3, verb=verb)

    _assert_all_read_the_registry(core, item, tick=4)


@pytest.mark.parametrize("verb", ["write", "write_cas"])
def test_an_interrupt_during_a_write_leaves_no_old_copy(verb: str) -> None:
    core, item = _fail_a_write("lazy", verb, _Fault("state_log", "invalidate", "reader"), KeyboardInterrupt())

    _assert_all_read_the_registry(core, item, tick=3)


def test_a_retry_after_a_reclaim_between_the_grant_and_the_commit_reaches_the_reader() -> None:
    """The documented recovery from ``CommitNotAllowed``: call ``write()`` again."""
    core, item = _shared_item(crash_recovery=CrashRecoveryConfig(heartbeat_timeout_ticks=10, max_hold_ticks=30))
    commit = core.coordinator.commit

    def reclaimed_first(**kwargs: Any) -> Any:
        core.coordinator.commit = commit
        _read(core, item, "other", tick=100)  # another agent's call runs the sweep
        return commit(**kwargs)

    core.coordinator.commit = reclaimed_first
    with pytest.raises(CommitNotAllowed):
        _write(core, item, "new", tick=2)
    _write(core, item, "new", tick=101)

    assert core.registry.get_content(item) == "new"
    _assert_all_read_the_registry(core, item, tick=102)


@pytest.mark.parametrize("verb", ["write", "write_cas"])
def test_an_agent_registered_while_a_write_signals_its_readers(verb: str) -> None:
    core, item = _shared_item()
    reader = core._agents_by_name["reader"]

    class RegistersAnotherWhenAsked:
        """The reader's binding. Asked for its id, it registers an agent, as
        another thread could at any step of a loop over the agents."""

        runtime = reader.runtime

        @property
        def agent_id(self) -> UUID:
            core.register_agent("late")
            return reader.agent_id

    core._agents_by_name["reader"] = RegistersAnotherWhenAsked()
    _write(core, item, "new", tick=2, verb=verb)

    _assert_all_read_the_registry(core, item, tick=3)


def test_a_write_that_changed_nothing_leaves_the_copies_in_use() -> None:
    core, item = _shared_item()

    def gives_up(_entry: Any) -> tuple[str, str | None]:
        raise LookupError("the caller has nothing to write")

    with pytest.raises(LookupError):
        core.write_cas(agent_name="writer", artifact_id=item, make_content=gives_up, now_tick=2)

    assert [core.runtime(name).cache.has_valid(item) for name in AGENTS] == [True] * 3


def test_a_ccsstore_reader_gets_the_put_after_one_whose_log_raised() -> None:
    log = _RaisesOnce(_Fault("state_log", "commit", "writer"), _LogDown())
    store = CCSStore(state_log=log)
    store.put(("writer", "shared"), "plan", {"v": "old"})
    assert store.get(("reader", "shared"), "plan").value == {"v": "old"}
    log.armed = True
    with pytest.raises(_LogDown):
        store.put(("writer", "shared"), "plan", {"v": "interrupted"})
    store.put(("writer", "shared"), "plan", {"v": "new"})

    assert store.get(("reader", "shared"), "plan").value == {"v": "new"}


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
def test_a_langgraph_reader_gets_the_commit_after_one_that_could_not_be_encoded(strategy: str) -> None:
    adapter = LangGraphAdapter(strategy_name=strategy)
    for name in ("writer", "reader"):
        adapter.register_agent(name)
    item = adapter.register_artifact(name="plan.md", content="old").id
    adapter.before_node(agent_name="reader", artifact_ids=[item], now_tick=1)
    with pytest.raises(UnicodeEncodeError):
        adapter.commit_outputs(agent_name="writer", writes={item: UNENCODABLE}, now_tick=2)
    adapter.commit_outputs(agent_name="writer", writes={item: "new"}, now_tick=3)

    context = adapter.before_node(agent_name="reader", artifact_ids=[item], now_tick=4)
    assert context[item]["content"] == "new"
