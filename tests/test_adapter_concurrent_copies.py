# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What an agent reads next when a peer's call lands inside its own.

The coordinator takes an agent's grant away under its lock and the agent's copy
is dropped at once or by a signal. Each test lands that inside a call which is
about to store a copy itself, as another thread can.
"""

from __future__ import annotations

import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from functools import partial
from itertools import count
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.adapters.base import CoherenceAdapterCore
from ccs.coordinator.service import CrashRecoveryConfig
from ccs.core.exceptions import CoherenceError, RegistryLockTimeout
from ccs.core.states import MESIState
from ccs.core.types import ArtifactCacheEntry

KEEPS_A_COPY = ["lazy", "lease", "access_count", "eager", "broadcast"]
RECLAIMS_AT = 100  # long after an agent silent since tick 2 has timed out


def _core(strategy: str, *agents: str, **callbacks: Any) -> tuple[CoherenceAdapterCore, UUID]:
    """A core whose ``agents`` have all read one item, and whose grants a sweep
    takes back after 10 silent ticks."""
    core = CoherenceAdapterCore(
        strategy_name=strategy,
        instance_id=str(uuid4()),
        crash_recovery=CrashRecoveryConfig(heartbeat_timeout_ticks=10, max_hold_ticks=1000),
        **callbacks,
    )
    for name in ("agent", "peer"):
        core.register_agent(name)
    item = core.register_artifact(name="plan.md", content="old").id
    for name in agents:
        _read(core, item, name, tick=1)
    return core, item


def _read(core: CoherenceAdapterCore, item: UUID, agent: str, *, tick: int) -> str:
    return core.read(agent_name=agent, artifact_id=item, now_tick=tick).content


def _write(core: CoherenceAdapterCore, item: UUID, content: str, *, tick: int, agent: str = "peer") -> None:
    core.write(agent_name=agent, artifact_id=item, content=content, now_tick=tick)


def _write_cas(core: CoherenceAdapterCore, item: UUID, content: str, *, tick: int, agent: str = "peer") -> None:
    core.write_cas(agent_name=agent, artifact_id=item, make_content=lambda _entry: (content, None), now_tick=tick)


class _Peer:
    """Another thread's call, landed as early as the locks allow at one step of
    an agent's own call.

    When that call holds the registry the peer's waits, as it would anywhere,
    and lands when the hold ends. Otherwise it lands before the step goes on.
    """

    def __init__(self, core: CoherenceAdapterCore, action: Callable[[], None]) -> None:
        self._core, self._action = core, action
        self._waits_or_landed = threading.Event()
        self._failed: list[BaseException] = []
        self._thread = threading.Thread(target=self._run, daemon=True)

    def lands_after(self, step: str, patch: pytest.MonkeyPatch) -> _Peer:
        """At the next ``step`` of the coordinator or the strategy. The
        strategy's ``on_fetch`` is the last one before a copy is stored."""
        owner = self._core.strategy if step.startswith("on_") else self._core.coordinator
        return self.lands_at(owner, step, patch)

    def lands_at(self, owner: object, step: str, patch: pytest.MonkeyPatch, *, before: bool = False) -> _Peer:
        original = getattr(owner, step)

        def stepped(*args: Any, **kwargs: Any) -> Any:
            patch.setattr(owner, step, original)
            if before:
                self._land()
                return original(*args, **kwargs)
            result = original(*args, **kwargs)
            self._land()
            return result

        patch.setattr(owner, step, stepped)
        return self

    def _land(self) -> None:
        self._thread.start()
        assert self._waits_or_landed.wait(10)

    def _run(self) -> None:
        try:
            with self._core.registry.abort_guard(deadline=time.monotonic()):
                pass
        except RegistryLockTimeout:
            self._waits_or_landed.set()
        try:
            self._action()
        except BaseException as exc:  # noqa: BLE001 - reported by landed()
            self._failed.append(exc)
        self._waits_or_landed.set()

    def landed(self) -> None:
        self._thread.join(10)
        assert not self._thread.is_alive()
        assert self._failed == []


def _reclaim_then_write(core: CoherenceAdapterCore, item: UUID) -> None:
    """The peer's calls find the agent silent: a sweep, then a write."""
    core.heartbeat(agent_name="peer", now_tick=RECLAIMS_AT)
    _write(core, item, "new", tick=RECLAIMS_AT)


def _assert_reads_the_registry(core: CoherenceAdapterCore, item: UUID, *, tick: int) -> None:
    """The agent's next read, and the one after, return the registry's content,
    and the coordinator counts the copy, so the next write signals it."""
    current = core.registry.get_content(item)
    assert [_read(core, item, "agent", tick=tick) for _ in range(2)] == [current] * 2
    state = core.registry.get_agent_state(item, core.agent_id_for("agent"))
    assert state not in (None, MESIState.INVALID)
    entry = core.runtime("agent").cache.get(item)
    assert entry is not None
    assert entry.local_version == core.registry.get_artifact(item).version


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
def test_a_write_lands_while_an_agent_reads_its_copy(strategy: str, monkeypatch: pytest.MonkeyPatch) -> None:
    core, item = _core(strategy, "agent", "peer")
    peer = _Peer(core, lambda: _write(core, item, "new", tick=2)).lands_after("on_read", monkeypatch)
    _read(core, item, "agent", tick=2)
    peer.landed()

    _assert_reads_the_registry(core, item, tick=3)


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize("step", ["fetch", "on_fetch"])
@pytest.mark.parametrize("held_before", [False, True], ids=["first-read", "read-before"])
def test_a_write_lands_while_an_agent_fetches(
    held_before: bool, step: str, strategy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    core, item = _core(strategy, "peer")
    if held_before:
        _read(core, item, "agent", tick=1)
        core.recover(agent_name="agent", now_tick=1)
    peer = _Peer(core, lambda: _write(core, item, "new", tick=2)).lands_after(step, monkeypatch)
    assert _read(core, item, "agent", tick=2) == "old"
    peer.landed()

    _assert_reads_the_registry(core, item, tick=3)


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize("step", ["on_read", "fetch", "on_fetch"])
def test_a_reclaim_and_a_write_land_while_an_agent_reads(
    step: str, strategy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Alone with the item, the agent holds a grant the sweep can take back."""
    core, item = _core(strategy, *(["agent"] if step == "on_read" else []))
    peer = _Peer(core, lambda: _reclaim_then_write(core, item)).lands_after(step, monkeypatch)
    _read(core, item, "agent", tick=2)
    peer.landed()

    _assert_reads_the_registry(core, item, tick=RECLAIMS_AT + 1)


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize(
    ("write", "step"),
    [(_write, "commit"), (_write, "on_fetch"), (_write_cas, "commit_cas"), (_write_cas, "on_fetch")],
)
def test_a_write_lands_after_an_agents_own(
    write: Callable[..., None], step: str, strategy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    core, item = _core(strategy, "agent", "peer")
    peer = _Peer(core, lambda: _write(core, item, "new", tick=2)).lands_after(step, monkeypatch)
    write(core, item, "the agent's own", tick=2, agent="agent")
    peer.landed()

    assert core.registry.get_content(item) == "new"
    _assert_reads_the_registry(core, item, tick=3)


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize("step", ["commit", "on_fetch"])
def test_a_reclaim_lands_after_an_agents_own_write(
    step: str, strategy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    core, item = _core(strategy, "agent", "peer")
    peer = _Peer(core, lambda: _reclaim_then_write(core, item)).lands_after(step, monkeypatch)
    _write(core, item, "the agent's own", tick=2, agent="agent")
    peer.landed()

    assert core.registry.get_content(item) == "new"
    _assert_reads_the_registry(core, item, tick=RECLAIMS_AT + 1)


@pytest.mark.parametrize(
    ("strategy", "writer"), [*((strategy, "agent") for strategy in KEEPS_A_COPY), ("eager", "peer"), ("broadcast", "peer")]
)
def test_a_write_cas_loses_no_update_stored_meanwhile(
    strategy: str, writer: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One thread of the agent stores a new version, from its own ``write_cas``
    or a peer's broadcast, while another adds a line through ``write_cas``."""
    core, item = _core(strategy, "agent", "peer")
    runtime = core.runtime("agent")
    derived = threading.Event()
    seen: list[tuple[int, str]] = []

    def add_a_line(entry: ArtifactCacheEntry) -> tuple[str, None]:
        text = core.content(agent_name="agent", artifact_id=item)
        seen.append((entry.local_version, text))
        derived.set()
        return f"{text}+line", None

    # The runtime's own call: the adapter's first records a heartbeat, which
    # would wait here for the hold to end.
    adding = threading.Thread(
        target=lambda: runtime.write_cas(item, make_content=add_a_line, now_tick=2), daemon=True
    )
    put = runtime.cache.put

    def put_then_wait(*args: Any) -> None:
        monkeypatch.setattr(runtime.cache, "put", put)
        put(*args)
        adding.start()
        assert derived.wait(10)

    monkeypatch.setattr(runtime.cache, "put", put_then_wait)
    _write_cas(core, item, "new", tick=2, agent=writer)
    adding.join(10)

    assert not adding.is_alive()
    assert seen == [(2, "new")]
    assert core.registry.get_content(item) == "new+line"


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
@pytest.mark.parametrize("before", [True, False], ids=["before", "after"])
@pytest.mark.parametrize("step", ["get", "put_if_unchanged"])
def test_a_read_from_the_copy_pairs_a_version_with_its_text(
    step: str, before: bool, strategy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another thread of the agent writes at each step of the read."""
    core, item = _core(strategy, "agent", "peer")
    runtime = core.runtime("agent")
    peer = _Peer(core, lambda: _write(core, item, "new", tick=2, agent="agent"))
    peer.lands_at(runtime.cache, step, monkeypatch, before=before)
    answer = runtime.read(item, now_tick=2)
    peer.landed()

    assert (answer.version, answer.content) in {(1, "old"), (2, "new")}


@pytest.mark.parametrize("writer", ["agent", "peer"])
def test_a_read_while_a_copy_is_stored_pairs_a_version_with_its_text(
    writer: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Other threads of the agent read just before and just after its own write,
    or a broadcast, stores the new version."""
    core, item = _core("eager", "agent", "peer")
    runtime = core.runtime("agent")
    answers: list[tuple[int, str]] = []

    def read() -> None:
        answer = runtime.read(item, now_tick=2)
        answers.append((answer.version, answer.content))

    before, after = (threading.Thread(target=read, daemon=True) for _ in range(2))
    put = runtime.cache.put

    def put_between_reads(*args: Any) -> None:
        monkeypatch.setattr(runtime.cache, "put", put)
        before.start()
        before.join(0.1)
        put(*args)
        after.start()
        after.join(0.1)

    monkeypatch.setattr(runtime.cache, "put", put_between_reads)
    _write(core, item, "new", tick=2, agent=writer)
    before.join(10)
    after.join(10)

    assert len(answers) == 2
    assert set(answers) <= {(1, "old"), (2, "new")}


def _yield_after(patch: pytest.MonkeyPatch, owner: object, step: str) -> None:
    """Let another thread run after ``step``: before the copy it built is stored."""
    original = getattr(owner, step)

    def yielding(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        time.sleep(0)
        return result

    patch.setattr(owner, step, yielding)


def _reads_and_writes(core: CoherenceAdapterCore, item: UUID, name: str, turn: int) -> None:
    """Ten calls of one agent, mostly reads. A refused write is an answer too."""
    for call in range(turn, turn + 10):
        try:
            if call % 5 == 0:
                _write(core, item, f"{name}-{call}", tick=2, agent=name)
            elif call % 5 == 1:
                _write_cas(core, item, f"{name}-{call}", tick=2, agent=name)
            else:
                _read(core, item, name, tick=2)
        except CoherenceError:
            continue


def _agents_on_an_old_copy(core: CoherenceAdapterCore, item: UUID) -> list[str]:
    """Agents whose next read would use a copy the coordinator does not count,
    or that is not the current version and text."""
    artifact, text = core.registry.get_artifact(item), core.registry.get_content(item)
    old = []
    for name in core.agent_names():
        entry = core.runtime(name).cache.get(item)
        if entry is None or entry.state == MESIState.INVALID:
            continue
        state = core.registry.get_agent_state(item, core.agent_id_for(name))
        current = (entry.local_version, core.content(agent_name=name, artifact_id=item)) == (artifact.version, text)
        if state in (None, MESIState.INVALID) or not current:
            old.append(name)
    return old


@pytest.fixture
def switches_often() -> Iterator[None]:
    """Let threads take turns after almost every step."""
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(interval)


def _run_together(*calls: Callable[[], None]) -> None:
    """Run each call on a thread of its own; all of them end, and none raises."""
    failed: list[BaseException] = []

    def run(call: Callable[[], None]) -> None:
        try:
            call()
        except BaseException as exc:  # noqa: BLE001 - reported below
            failed.append(exc)

    threads = [threading.Thread(target=run, args=(call,), daemon=True) for call in calls]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert not any(thread.is_alive() for thread in threads)
    assert failed == []


@pytest.mark.usefixtures("switches_often")
@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
def test_no_agent_is_left_on_an_old_copy_by_threads(strategy: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Four agents read and write one item, each on a thread of its own."""
    core, item = _core(strategy, "agent", "peer")
    for name in ("third", "fourth"):
        core.register_agent(name)
    for step in ("on_read", "on_fetch"):
        _yield_after(monkeypatch, core.strategy, step)
    for _ in range(40):
        _run_together(
            *(partial(_reads_and_writes, core, item, name, turn) for turn, name in enumerate(core.agent_names()))
        )
        assert _agents_on_an_old_copy(core, item) == []


@pytest.mark.usefixtures("switches_often")
@pytest.mark.parametrize("strategy", ["lazy", "eager"])
def test_callbacks_and_reclaims_do_not_block_the_agents(strategy: str) -> None:
    """The log callbacks run inside the agents' calls and read the registry and
    a copy, while another agent's reads take silent writers' grants back. The
    agents work until several reclaims have landed."""
    made: list[CoherenceAdapterCore] = []
    triggers: Counter[str] = Counter()

    def read_back(entry: dict[str, Any]) -> None:
        triggers[entry.get("trigger", "")] += 1
        for core in made:
            core.registry.get_state_map(item)
            core.content(agent_name="agent", artifact_id=item)

    core, item = _core(strategy, "agent", "peer", state_log=read_back, content_audit_log=read_back)
    core.register_agent("sweeper")
    made.append(core)

    def until_reclaimed(call: Callable[[int], object], ticks: Iterator[int]) -> None:
        while triggers["reclaim_heartbeat"] < 5:
            call(next(ticks))

    _run_together(
        partial(until_reclaimed, lambda tick: _read(core, item, "sweeper", tick=tick), count(RECLAIMS_AT, 5)),
        partial(until_reclaimed, partial(_reads_and_writes, core, item, "agent"), count()),
        partial(until_reclaimed, partial(_reads_and_writes, core, item, "peer"), count()),
    )

    assert _agents_on_an_old_copy(core, item) == []


@pytest.mark.parametrize("strategy", KEEPS_A_COPY)
def test_a_name_registered_while_another_thread_registers_it_gets_the_signals(
    strategy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    core, item = _core(strategy)
    other = threading.Thread(target=core.register_agent, args=("late",), daemon=True)
    subscribe = core.event_bus.subscribe

    def subscribe_then_let_the_other_go(**handlers: Any) -> None:
        monkeypatch.setattr(core.event_bus, "subscribe", subscribe)
        assert "late" not in core.agent_names()  # no thread finds it before it gets the signals
        subscribe(**handlers)
        other.start()
        other.join(0.3)  # it ends here, or waits for this registration to end

    monkeypatch.setattr(core.event_bus, "subscribe", subscribe_then_let_the_other_go)
    core.register_agent("late")
    other.join(10)
    assert not other.is_alive()

    _read(core, item, "late", tick=1)
    _write(core, item, "new", tick=2)

    assert _read(core, item, "late", tick=3) == "new"


@pytest.mark.usefixtures("switches_often")
@pytest.mark.parametrize("strategy", ["lazy", "eager"])
def test_one_name_registered_by_several_threads_has_one_runtime(strategy: str) -> None:
    """Each thread registers a new name and reads through it at once."""
    core, item = _core(strategy)
    for turn in range(40):
        name, runtimes = f"late-{turn}", []

        def register_and_read(name: str = name, runtimes: list[Any] = runtimes) -> None:
            core.register_agent(name)
            runtimes.append(core.runtime(name))
            _read(core, item, name, tick=turn)

        _run_together(*[register_and_read] * 4)
        _write(core, item, f"text {turn}", tick=turn)

        assert all(runtime is core.runtime(name) for runtime in runtimes)
        assert _read(core, item, name, tick=turn) == f"text {turn}"


def test_a_log_callback_registers_an_agent_while_another_thread_registers_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The callback runs while the registry is held, and the other thread's
    registration waits for the registry to record its heartbeat."""
    waiting = threading.Event()
    made: list[CoherenceAdapterCore] = []

    def register_from_the_callback(_entry: dict[str, Any]) -> None:
        if not made:
            return
        core = made.pop()
        original = core.coordinator.record_heartbeat

        def record_heartbeat(**kwargs: Any) -> Any:
            waiting.set()
            return original(**kwargs)

        monkeypatch.setattr(core.coordinator, "record_heartbeat", record_heartbeat)
        other.start()
        assert waiting.wait(10)
        core.register_agent("from-the-callback")

    core, item = _core("lazy", state_log=register_from_the_callback)
    other = threading.Thread(target=core.register_agent, args=("late",), daemon=True)
    made.append(core)

    _run_together(partial(_read, core, item, "agent", tick=1))
    other.join(10)

    assert not other.is_alive()
    assert core.agent_names() == ["agent", "from-the-callback", "late", "peer"]
