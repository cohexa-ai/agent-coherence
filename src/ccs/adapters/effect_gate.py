# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Effect-ordering gate wrapper (EO-5) -- the builder-facing surface.

``gate()`` is a plain-Python drop-in over a :class:`CoherentVolume` handle:
capture an input's decision-time ``(version, owner_generation)`` pair, run the
caller's decision, re-read the pair at the effect boundary, and fire the
escaping effect only if BOTH are unchanged; else HOLD (raise
:class:`~ccs.core.exceptions.StaleView`) before the effect runs. The two
comparands answer different questions: the version answers "is the value still
the one ``decide`` saw", the ownership generation answers "is the grant it was
read under still standing" -- a sweep reclamation of a stalled holder advances
the generation WITHOUT a version move, which a version-only check cannot see
(the same distinction the read-generation fence draws at the commit seam). One
revocation moves neither comparand: a peer's pessimistic write-acquire ends
the caller's grant with no commit (version unmoved) and no epoch bump
(``trigger="write"`` is deliberately outside ``EPOCH_BUMP_TRIGGERS``), so the
re-validate additionally requires the read that answers it to be served under
a STANDING grant -- a stale-status re-read HOLDs. That re-read travels
``verify_only`` so the coordinator does NOT re-grant the preempted holder on
it; the HOLD is level-triggered, so a bare re-check re-HOLDs until
``reacquire()`` re-mints a live grant rather than silently re-arming the
preempted decision on retry.
It reuses the shipped ``CoherentVolume`` optimistic-concurrency primitives and
never reimplements the coordinator gate.

Honest scope:

- **Escaping effects only.** A pure *write* effect uses
  :meth:`CoherentVolume.write_cas_at` directly -- that is the atomic, no-window
  path; wrapping it here would add nothing over the shipped CAS.
- **Ordering, not rollback** (the gate fires pre-effect and never rolls back).
  For an escaping effect there is a residual re-validate -> fire window this
  layer cannot close (the effect escapes), so the gate *narrows* a stale fire, it
  does not *eliminate* it.
- **Single-host, cooperative opt-in, deny is pull-not-push, correctness first.**
- **Single-artifact read-set.** Gating on several mutually-consistent inputs is
  the shipped in-process ``CoordinatorService.effect_gate`` (a coherent cut), not
  this wrapper.
- **A record of the attempt, not of the effect.** With ``idempotency_key=`` the
  effect runs only under a record of the key begun before it, and the call
  returns that record ``unknown``. The library never observes the effect's
  target: ``confirmed`` is the caller's evidence, and the re-validate -> fire
  window is the same as without a key.

The HOLD is *raised* (a drop-in guard). Recover with ``volume.reacquire(path)``
for fresh bytes, then re-decide and re-gate.
"""

from __future__ import annotations

import collections.abc
import contextlib
import functools
import gc
import inspect
import itertools
import os
import sys
import types
import weakref
from dataclasses import dataclass
from typing import TYPE_CHECKING, AsyncIterator, Callable, Container, Iterator, NamedTuple, TypeVar

from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    HOLD_CONTENT_CLAIM_ABSENT,
    HOLD_GENERATION_UNCONFIRMED,
    HOLD_GRANT_PREEMPTED,
    HOLD_GRANT_RECLAIMED,
    HOLD_INPUT_VANISHED,
    HOLD_READ_DENIED,
    HOLD_SPLIT_PAIR,
    HOLD_VERSION_MOVED,
    HOLD_VERSION_UNCONFIRMED,
    KEY_STATE_FRESH,
    KEY_STATE_NOT_CHECKED,
    KEY_STATE_RECORDED,
    KEY_STATE_UNKNOWN,
    SPLIT_PAIR_REASON,
    CoherenceError,
    EffectNotRun,
    InvariantViolationError,
    StaleView,
)
from ccs.core.fence import classify_hold
from ccs.core.types import (
    EffectBeginAdmitted,
    EffectRecord,
    FenceComparands,
    check_effect_key,
    check_payload_digest,
)

if TYPE_CHECKING:
    from ccs.adapters.coherent_volume import CoherentVolume
    from ccs.core.effect_wire import BeginOutcome

_Decision = TypeVar("_Decision")
_Result = TypeVar("_Result")


def gate(
    volume: "CoherentVolume",
    path: str | os.PathLike[str],
    *,
    decide: Callable[[bytes], _Decision],
    effect: Callable[[_Decision], _Result],
    idempotency_key: str | None = None,
    payload_digest: str | None = None,
) -> _Result | EffectRecord:
    """Fire ``effect`` only if ``path`` is unchanged from the version ``decide``
    saw AND the grant it was read under still stands; otherwise raise
    :class:`~ccs.core.exceptions.StaleView` before firing.

    Steps:

    1. Capture ``(bytes, version, owner_generation)`` from ONE
       ``read_with_version_generation`` (the value and both comparands come from
       the same read -- the split-comparand discipline that keeps a
       stale-derived decision from firing).
    2. ``decision = decide(bytes)``.
    3. Re-read the current ``(version, owner_generation)`` at the effect
       boundary. If either moved, the file vanished, or the coordinator could
       not confirm either comparand (a degraded read surfaces version ``0``; an
       older / denying / degraded coordinator surfaces generation ``None``),
       the gate HOLDs: it raises ``StaleView`` carrying
       ``expected_version`` / ``current_version`` and ``expected_generation`` /
       ``current_generation``, and the effect NEVER runs on unconfirmed or
       stale input. The generation leg is what catches the reclaim case: a
       sweep reclaimed this holder's grant (its decision is a zombie's) while
       the bytes -- and so the version -- never moved. The re-read must also
       itself be served under a STANDING grant: a peer's pessimistic
       write-acquire preempts this holder while moving NEITHER comparand (no
       commit yet, and ``trigger="write"`` does not bump the epoch), so a
       stale-status re-read HOLDs even with the pair unchanged.
    4. Otherwise fire ``effect(decision)`` and return its result.

    With ``idempotency_key=`` and ``payload_digest=``, the effect runs under a
    record of the key: the capture also asks for the registration of the row
    it read, and step 4 first begins the key's record
    (:meth:`CoherentVolume.effect_begin`) with that read as its one basis
    member. ``effect`` runs only when the begin admits a durable record, and
    the call returns that record, in state ``unknown``: the record says the
    effect may have run, never that it did. Settle it with
    :meth:`CoherentVolume.effect_settle` once the effect's own outcome is
    known. A HOLD whose version or ownership generation moved forward, on a
    read that reported a registration, also sends the begin: the store finds
    that basis stale, so it stores nothing and answers by the key's record
    when the key has one, and the HOLD says what the key holds
    (``key_state``). Every other HOLD sends nothing.

    Escaping effects only, single-host, ordering-not-rollback. The
    re-validate -> fire window is unclosable for an escaping effect. For a write
    effect use ``volume.write_cas_at`` directly.

    Args:
        volume: a ``CoherentVolume`` attached to the coordinator that tracks
            ``path``.
        path: the workspace-relative managed artifact whose
            ``(version, owner_generation)`` pair gates the effect (the
            single-artifact read-set).
        decide: ``(bytes) -> decision`` -- reads the captured bytes and returns a
            decision threaded to ``effect``.
        effect: ``(decision) -> result`` -- the escaping side effect, fired only
            if the input is unchanged at the re-validate point. With a key it
            must do its work when called: its return value is dropped.
        idempotency_key: the key the effect's record is kept under, 1 to 255
            UTF-8 bytes with no NUL. Pass it with ``payload_digest``, or
            neither.
        payload_digest: the lowercase SHA-256 hex digest of the effect's
            payload, computed by the caller; the payload never leaves this
            process.

    Returns:
        Without a key, the value ``effect`` returned. With one, the key's
        :class:`~ccs.core.types.EffectRecord` in state ``unknown``, begun
        before ``effect`` ran; never the value ``effect`` returned.

    Raises:
        StaleView: the input moved, vanished, or lost its grant between capture
            and fire, or the capture read was refused before ``decide`` ran
            because the bytes on disk are not the content at the coordinator's
            version (a peer's commit still reaching disk, an out-of-band edit,
            a commit whose disk write failed, or a write whose commit did not
            reach the coordinator). The effect did not run.
            Recover via ``volume.reacquire(path)`` then re-decide. A refusal
            from a peer's commit clears once that commit lands, so retry that
            for up to about a minute, the commit-landing bound; if it outlasts
            that, re-reading will not clear it: ``write()`` the bytes
            ``volume.reacquire(path)`` returned (or a merge of them) to record
            them, then re-decide. With a key, a HOLD this gate raised carries
            ``key_state``, one of :data:`~ccs.core.exceptions.KEY_STATES`, and
            ``begin_outcome``, the begin's answer when one was sent; a
            ``StaleView`` from the capture read or from ``decide`` carries
            ``key_state`` ``None``.
        EffectNotRun: with a key, the fence passed but the begin did not admit
            a durable record, so the effect did not run. Its ``key_state``
            says what the key holds; ``begin_outcome`` and ``record`` are the
            begin's answer and the record it carries.
        ValueError: only one of ``idempotency_key`` and ``payload_digest`` was
            passed. Nothing is read.
        EffectInputInvalid: the key or the digest is out of its bounds.
            Nothing is read.
        TypeError: ``decide`` or ``effect`` is not callable. With a key, also
            when ``effect`` is a coroutine, generator or async generator
            function (nothing is read), or when it returned a coroutine, a
            generator, an async generator or another awaitable that is not a
            future or a task. ``effect`` was called and may have done work
            first, so the record stays ``unknown``, settled by what its target
            shows. ``gate()`` ends what it returned first; when it could not
            end it in full, or cannot tell, the message says some of it may
            still be running, and to make sure it cannot run before any
            settle.
        InvariantViolationError: ``volume`` cannot report the grant state of
            its reads, so the fence cannot answer its third leg for it (see
            :func:`_require_grant_state`). A ``CoherentVolume`` always can; a
            duck-typed stand-in must declare both flags. Not a ``StaleView``,
            because no re-read can clear it -- but still under
            ``CoherenceError``, so an existing handler catches it.

    Any exception ``effect`` raises propagates as itself. With a key, the
    record then stays ``unknown`` until it is settled.
    """
    if not callable(decide):
        raise TypeError("gate() requires a callable decide=")
    if not callable(effect):
        raise TypeError("gate() requires a callable effect=")
    key = _effect_key(idempotency_key, payload_digest)
    if key is not None:
        _refuse_lazy_effect(effect)
        return _gate_keyed(volume, path, _KeyedCall(key, decide, effect))

    data, expected_version, expected_generation = volume.read_with_version_generation(
        path
    )
    decision = decide(data)
    check_fence(
        volume,
        path,
        expected_version=expected_version,
        expected_generation=expected_generation,
    )

    # Re-validate passed: fire. The residual re-validate -> fire window is
    # unclosable for an escaping effect; the gate gates pre-fire and never rolls
    # back.
    return effect(decision)


@dataclass(frozen=True)
class _EffectKey:
    key: str
    payload_digest: str


@dataclass(frozen=True)
class _KeyedCall:
    key: _EffectKey
    decide: Callable[[bytes], object]
    effect: Callable[[object], object]


@dataclass(frozen=True)
class _KeyedRead:
    """The one read ``decide`` ran on, with the key it is begun under: the
    basis member every begin of this call names."""

    key: _EffectKey
    path: str | os.PathLike[str]
    version: int
    generation: int | None
    registration: str | None

    def member(self) -> EffectBasisMember:
        return EffectBasisMember(
            os.fspath(self.path),
            self.version,
            owner_generation=self.generation,
            registration=self.registration,
        )

    def begin(self, volume: "CoherentVolume", member: EffectBasisMember) -> "BeginOutcome":
        return volume.effect_begin(
            self.key.key, payload_digest=self.key.payload_digest, basis_members=[member]
        )


def _effect_key(idempotency_key: object, payload_digest: object) -> _EffectKey | None:
    """The checked key of a call that passed one, ``None`` for a call that
    passed neither. Checked before anything is read, so a refused call sends
    no request and never runs ``decide``."""
    if idempotency_key is None and payload_digest is None:
        return None
    if idempotency_key is None or payload_digest is None:
        raise ValueError(
            "gate() takes idempotency_key= and payload_digest= together: pass "
            "both to record the effect under the key, or neither"
        )
    return _EffectKey(check_effect_key(idempotency_key), check_payload_digest(payload_digest))


def _gate_keyed(
    volume: "CoherentVolume", path: str | os.PathLike[str], call: _KeyedCall
) -> EffectRecord:
    """:func:`gate` with a key: the same capture, decision and fence, then
    ``effect`` only under a durable record begun for the key."""
    data, version, generation = volume.read_with_version_generation(
        path, want_registration=True
    )
    # Copied now, before decide() runs: the next read_with_version_generation,
    # whether decide() makes it or the fence does, replaces the field, and the
    # begin must name the row THIS read was served from.
    read = _KeyedRead(call.key, path, version, generation, volume.last_read_registration)
    decision = call.decide(data)
    verdict = _fence_verdict(volume, path, (version, generation))
    if verdict.reason is not None:
        raise _keyed_hold(volume, read, verdict)
    record = _admit(volume, read)
    _run_effect(call.effect, decision)
    return record


def _admit(volume: "CoherentVolume", read: _KeyedRead) -> EffectRecord:
    """Begin the key's record for an input the fence let through; return it
    when the begin admitted a durable one, else raise :class:`EffectNotRun`.

    The member is built before the guard: only a malformed coordinator or a
    stand-in reports a registration it cannot hold, and nothing has been sent
    yet, so that bug surfaces as itself. The guard catches what
    :meth:`CoherentVolume.effect_begin` documents, all of it a
    ``CoherenceError``; anything else is a bug in the volume and propagates.
    """
    member = read.member()
    try:
        outcome = read.begin(volume, member)
    except CoherenceError as exc:
        raise _not_run(read.path, _BEGIN_RAISED, None) from exc
    if isinstance(outcome, EffectBeginAdmitted) and outcome.durable:
        return outcome.record
    raise _not_run(read.path, _row_of(outcome, _ADMITTED_NOT_DURABLE), outcome)


def _refuse_lazy_effect(effect: Callable[[object], object]) -> None:
    """Refuse, before anything is read, an ``effect`` whose call only builds a
    coroutine, a generator or an async generator: nothing would run under the
    key it begins. A plain function that returns one is caught after it ran,
    by :func:`_run_effect`."""
    if any(_builds_lazily(target) for target in _call_targets(effect)):
        raise TypeError(
            "gate() with idempotency_key= drops what effect= returns, so effect= "
            "must do its work when called; it is a coroutine, generator or async "
            "generator function, whose call runs none of it. Nothing was read or begun"
        )


def _call_targets(effect: object) -> Iterator[object]:
    """Each object whose code runs when ``effect`` is called: the object and
    its type's ``__call__``, through every ``functools.partial`` layer.
    :mod:`inspect` unwraps a partial only down to a function or a bound
    method, so a partial of an object with an ``async __call__`` looks like
    a plain call to it."""
    while True:
        yield effect
        yield getattr(type(effect), "__call__", None)
        if not isinstance(effect, functools.partial):
            return
        effect = effect.func


def _builds_lazily(target: object) -> bool:
    """Whether calling ``target`` only builds a coroutine, a generator or an
    async generator."""
    return (
        inspect.iscoroutinefunction(target)
        or inspect.isgeneratorfunction(target)
        or inspect.isasyncgenfunction(target)
    )


_EXIT_DELIVERIES = 8
"""The most ``GeneratorExit`` deliveries the gate makes to end what ``effect``
returned: one where it is suspended, then one at each later suspension of its
cleanup. A cleanup nested d deep in one function needs d + 1; cleanups in
awaited coroutines end in one or two. The bound counts deliveries, not the
work a cleanup does on each."""

_FRAME_ATTRIBUTES: dict[type, str] = {
    types.CoroutineType: "cr_frame",
    types.GeneratorType: "gi_frame",
    types.AsyncGeneratorType: "ag_frame",
}
"""The frame of each native lazy type, keyed on its exact type: ``None`` once
the object ended. A look-alike's own attribute proves nothing."""

_AWAITED_ATTRIBUTES: dict[type, str] = {
    types.CoroutineType: "cr_await",
    types.GeneratorType: "gi_yieldfrom",
    types.AsyncGeneratorType: "ag_await",
}
"""What each native lazy type is suspended in, keyed on its exact type."""


def _native_step_types() -> dict[type, bool]:
    """The types of the steps CPython hands out: ``asend()``, ``aclose()`` or
    ``athrow()``, ``anext()`` with a default, and ``coroutine.__await__()``.
    Each maps to whether it can drive an object that is not native, which
    only ``anext()`` can. They have no public name, so they are read off
    steps made here. The async generator hooks are set aside meanwhile: this
    runs at import, which can be inside a running event loop."""

    async def stream() -> AsyncIterator[None]:
        yield

    async def work() -> None:
        pass

    hooks = sys.get_asyncgen_hooks()
    sys.set_asyncgen_hooks(None, None)
    try:
        unused, coroutine = stream(), work()
        following = anext(unused, None)
        steps = (unused.asend(None), unused.aclose(), following, coroutine.__await__())  # type: ignore[attr-defined]
        for step in steps:
            step.close()
        return {type(step): step is following for step in steps}
    finally:
        sys.set_asyncgen_hooks(*hooks)


_STEP_TYPES = _native_step_types()
_NATIVE_TYPES = (*_FRAME_ATTRIBUTES, *_STEP_TYPES)

_SUSPENDABLE = inspect.CO_GENERATOR | inspect.CO_COROUTINE | inspect.CO_ASYNC_GENERATOR
"""The code flags of a frame that can be suspended and resumed later."""

_ExitSteps = Iterator[Callable[[], object]]


def _run_effect(effect: Callable[[object], object], decision: object) -> None:
    """Run ``effect`` under its begun record, dropping what it returns.

    A coroutine, a generator or an async generator returned here runs its
    body only when something steps it, which nothing here will. It is ended
    first (:func:`_close_lazy`) and refused. The call itself ran and may
    have done work before it returned, so the record stays ``unknown``, for
    the caller to settle by what the effect's target shows -- never
    ``rejected`` on this error alone. A scheduled task or future is not
    refused: its work is already on its way. What ``effect`` returned is
    told apart before the close, so an error from that check reaches the
    caller as itself. An error its cleanup raised is the cause of the same
    refusal when :func:`_is_cleanup_failure` says so.

    The caller may keep the refusal, whose traceback keeps this frame. So
    ``returned`` is dropped before the raise: held by nothing else, it runs
    its last ``GeneratorExit`` handler here, not when the refusal goes. The
    close's error keeps this frame too, and dropping it here leaves no
    reference cycle, so a caller that drops the refusal drops it all.
    """
    returned = effect(decision)
    exits_of = _exits_for(returned)
    if exits_of is None:
        return
    kind = type(returned).__name__
    may_still_run, close_error = _close_lazy(returned, exits_of)
    del returned
    try:
        if close_error is None:
            raise _lazy_refusal(kind, may_still_run)
        raise _lazy_refusal(kind, may_still_run) from close_error
    finally:
        del close_error


def _close_lazy(
    returned: object, exits_of: Callable[[object], _ExitSteps]
) -> tuple[bool, BaseException | None]:
    """End ``returned``. Answer whether some of it may still run, with the
    error its cleanup raised, if one did.

    That error keeps the frames of the cleanup, and what their locals hold,
    such as an inner coroutine the cleanup started. So the frames that ran
    under this close are cleared (:func:`_clear_frames_of_the_close`), which
    ends what they hold here rather than when the caller drops the error. A
    close that raised nothing leaves them alone, since only other code can
    still hold them, except the frame of a helper Python dropped as it ran
    (:meth:`_Watched._read`). The close is a function of its own because its frame
    marks what ran under it: an error the ``effect`` call raised earlier ran
    under :func:`_run_effect` too.
    """
    watched = _Watched(returned)
    placed = {sys._getframe(): True, sys._getframe(1): None}
    exited, unplaced, close_error = False, False, None
    try:
        try:
            exited = _deliver_exits(returned, exits_of(returned), watched)
        except BaseException as error:
            if not _is_cleanup_failure(error):
                raise
            close_error = error
            unplaced = _clear_frames_of_the_close(error, placed, watched)
        watched.look_again()
        return unplaced or watched.may_still_run(exited), close_error
    finally:  # an error's or an interrupt's traceback keeps this frame
        placed.clear()
        watched.clear()
        del returned, close_error


def _suspended_chain(returned: object) -> Iterator[object]:
    """``returned``, if it is native, then each native object it is suspended
    in, through the steps that drive them. A last ``None`` says that the
    chain goes on and cannot be read: a step showed two objects it could
    drive, or none where it must drive one, or the chain came back to an
    object it had passed, so a step showed the wrong one."""
    step, passed = returned, set()
    while _is_native(step):
        if id(step) in passed:
            yield None
            return
        if type(step) in _AWAITED_ATTRIBUTES:
            passed.add(id(step))
            yield step
            step = _awaited_by(step)
            continue
        driven = _driven_by(step)
        if len(driven) != 1:
            if driven or not _STEP_TYPES[type(step)]:
                yield None
            return
        (step,) = driven


def _is_native(held: object) -> bool:
    """Whether ``held`` is one of CPython's own lazy objects or steps. Its
    type is compared by identity: a lookup would hash it, and a metaclass can
    make its classes unhashable."""
    return any(type(held) is native for native in _NATIVE_TYPES)


def _is_step(held: object) -> bool:
    return any(type(held) is step for step in _STEP_TYPES)


def _driven_by(step: object) -> list[object]:
    """The native objects and steps ``step`` refers to. The one it drives is
    among them, and a value or a default it carries can be too. The types
    have no attribute for it, so this asks the garbage collector."""
    return [each for each in gc.get_referents(step) if _is_native(each)]


def _frame_of(step: object) -> types.FrameType | None:
    return getattr(step, _FRAME_ATTRIBUTES[type(step)])


def _awaited_by(step: object) -> object:
    return getattr(step, _AWAITED_ATTRIBUTES[type(step)])


def _variables_of(step: object) -> list[object]:
    """What the native ``step`` refers to, its local variables among them,
    with the value of each closure variable in place of its cell."""
    held = gc.get_referents(step)
    cells = [each for each in held if type(each) is types.CellType]
    return [each for each in held if type(each) is not types.CellType] + gc.get_referents(*cells)


def _holds_another(step: object) -> bool:
    """Whether ``step`` refers to a native object besides what it awaits. An
    ``async for`` refers to its stream once more than the variable does."""
    awaited = _awaited_by(step)
    expected = [awaited, *(_driven_by(awaited) if _is_step(awaited) else ())]
    for each in filter(_is_native, _variables_of(step)):
        at = next((index for index, one in enumerate(expected) if one is each), None)
        if at is None:
            return True
        del expected[at]
    return False


def _has_ended(frame: types.FrameType) -> bool:
    """Whether ``frame`` finished. One that can still run belongs to what runs
    it, and shows the garbage collector nothing, not even its code."""
    return any(each is frame.f_code for each in gc.get_referents(frame))


class _Watched:
    """The coroutines, generators and async generators of one close that have
    not ended.

    The gate keeps none of them alive. Python drops a helper once what
    awaited it moves on, and the rest of the helper's cleanup runs there,
    before its caller's. Held here, it would run after its caller's, which
    may have closed what it needs, or may wait for what it releases. So each
    one is watched through a weak reference. Its frame stays with that: it
    shows what a helper was awaiting when it was dropped. But a frame keeps
    its variables, and a stream or a coroutine in one would end late in the
    same way. The frame of an object that holds another one is not kept, and
    whether that object ended can then not be told once it is gone. Any other
    variable does go late, after the caller's cleanup, when something still
    refers to a helper that ended or when Python dropped it in the middle of
    its cleanup: without those frames, far more objects would go unseen.
    """

    def __init__(self, returned: object) -> None:
        self._open: dict[weakref.ref[object], types.FrameType | None] = {}
        self._dropped: list[types.FrameType] = []
        self._lost_one = False
        self._native = _is_native(returned)
        self._watch(returned, set())
        # By identity, so that none of them is kept, and with its code, since
        # Python gives the identity of one that went to a new one.
        frames = [_frame_of(step) for step in _suspended_chain(returned) if step is not None]
        self._to_close = {id(frame): frame.f_code for frame in frames if frame is not None}

    def _watch(self, held: object, passed: set[weakref.ref[object]]) -> None:
        """Watch ``held`` and each native object it is suspended in, up to
        the first one already ``passed`` in this round: the rest was too."""
        for step in _suspended_chain(held):
            if step is None:
                self._lost_one = True
                continue
            seen_as = weakref.ref(step)
            if seen_as in passed:
                return
            passed.add(seen_as)
            if (frame := _frame_of(step)) is None:
                self._open.pop(seen_as, None)
            else:
                self._open[weakref.ref(step, self._note_gone)] = None if _holds_another(step) else frame

    def _note_gone(self, reference: weakref.ref[object]) -> None:
        """Called by Python as an object goes. The frame of one that ended is
        let go of here, and its variables with it. One that did not end runs
        the rest of its cleanup next. Another thread can be the one that
        dropped it, so it leaves ``_open`` only once the rest is noted."""
        if reference not in self._open:  # it ended, and look_again() had asked
            return
        frame = self._open[reference]
        if frame is None:
            self._lost_one = True
        elif not _has_ended(frame):
            self._dropped.append(frame)
        del self._open[reference]

    def look_again(self) -> None:
        """Follow what the last delivery set off. An object still open can
        await another one now, and one that was dropped has run the rest of
        its cleanup. Reading what that one left can drop more of them, and a
        cleanup that awaits a new object each time has no end, so the rounds
        are bounded."""
        for _ in range(_EXIT_DELIVERIES):
            passed: set[weakref.ref[object]] = set()
            for reference in list(self._open):
                self._watch(reference(), passed)
            dropped, self._dropped = self._dropped, []
            if not dropped:
                return
            while dropped:
                self._read(dropped.pop())
        self._lost_one = True

    def _read(self, frame: types.FrameType) -> None:
        """Watch the native objects that ``frame``, whose own object is gone,
        refers to: its cleanup can have awaited one that someone else keeps.
        Dropped in the middle of that cleanup, it refers last to what it was
        awaiting, and is in a reference cycle with the exit it was handling,
        so it is cleared to let go of that one here. If it can still run, an
        event loop took its async generator over, and may end it later."""
        if not _has_ended(frame):
            self._lost_one = True
            return
        held = gc.get_referents(frame)
        for each in filter(_is_native, held):
            self._watch(each, set())
        if _is_native(held[-1]):
            _clear(frame)

    def is_to_close(self, frame: types.FrameType) -> bool:
        """Whether ``frame`` is one that the object to close, or what it was
        suspended in, had before the close."""
        return self._to_close.get(id(frame)) is frame.f_code

    def may_still_run(self, exited: bool) -> bool:
        """Whether part of what ``effect`` returned may still run after the
        close. A native coroutine, generator or async generator has ended
        once its frame is gone (its running flag is no witness: it stays set
        after a good close on some Python versions). CPython closes an
        awaited one only once, so one whose cleanup stops again outlives the
        object that awaited it when someone else keeps it: each one is
        asked, and one that could not be read may still run. With no native
        object at all, only a delivery that ``exited`` the object ended it."""
        return bool(self._open or self._dropped or self._lost_one) if self._native else not exited

    def clear(self) -> None:
        self._open.clear()
        self._dropped.clear()


_ONE_HOLDER = 3
"""What ``sys.getrefcount`` answers for a variable's object that one other
holder refers to: that holder, the variable and the call's own argument."""


def _clear(frame: types.FrameType) -> None:
    """Clear ``frame``. A ``locals()`` call left a copy of its variables,
    which Python 3.11 and 3.12 empty only when ``f_locals`` is read again.
    That is the dict the call returned, so one that something besides the
    frame refers to is left as it is: the program may read it later."""
    with contextlib.suppress(RuntimeError):  # still executing
        frame.clear()
        copied = next((each for each in gc.get_referents(frame) if type(each) is dict), None)
        if copied is not None and sys.getrefcount(copied) == _ONE_HOLDER:
            frame.f_locals  # noqa: B018


def _clear_frames_of_the_close(
    error: BaseException, placed: dict[types.FrameType, bool | None], watched: _Watched
) -> bool:
    """Clear each frame that ran under the close and that ``error`` or an
    error it chains keeps, itself or as a caller, and answer whether the gate
    could not place one of them (:func:`_place`). Frames of other code are
    left alone: a caller, a task or another thread may still read them. So
    are those that did not finish: clearing a suspended one on Python 3.11
    and 3.12 closes its object, which a task may be running. Clearing
    releases locals: a finalizer that runs then can chain another error, and
    an object only they held goes. So this repeats until it finds no new
    frame."""
    kept: dict[types.FrameType, None] = {}
    done: set[types.FrameType] = set()
    unplaced = False
    while True:
        for chained in _chained_errors(error):
            for frame in _frames_of(chained):
                unplaced = _place(frame, placed, watched) is None or unplaced
                kept.update(dict.fromkeys(_with_callers(frame, kept)))
        fresh = [frame for frame in kept if placed.get(frame) and frame not in done and _has_ended(frame)]
        if not fresh:
            return unplaced
        for frame in fresh:
            _clear(frame)
        done.update(fresh)
        watched.look_again()


def _with_callers(frame: types.FrameType, known: Container[types.FrameType]) -> list[types.FrameType]:
    """``frame`` and its callers, up to the first one that is ``known``."""
    callers = []
    step: types.FrameType | None = frame
    while step is not None and step not in known:
        callers.append(step)
        step = step.f_back
    return callers


def _place(
    frame: types.FrameType, placed: dict[types.FrameType, bool | None], watched: _Watched
) -> bool | None:
    """Whether ``frame`` ran under the close: ``None`` when it cannot be told.

    A finished frame still names its caller, so the callers are followed
    until one is already ``placed``; each one passed gets the same answer.
    A chain that ends first is other code's, unless it ends at a coroutine's
    or a generator's frame. That one is suspended, or finished on Python
    3.11, which forgets its caller. If it is not a frame the close set out to
    end, it could be a helper the cleanup awaited.

    A frame names who ran it last, not when. An error that the returned
    object, or a worker the cleanup ran, raised before the close and the
    cleanup chains is taken for the close's: its locals go, and what only
    they held is finalized here.
    """
    path: list[types.FrameType] = []
    step: types.FrameType | None = frame
    while step is not None and step not in placed:
        path.append(step)
        step = step.f_back
    if step is not None:
        ran_here = placed[step]
    elif watched.is_to_close(path[-1]):
        ran_here = True
    else:
        ran_here = None if path[-1].f_code.co_flags & _SUSPENDABLE else False
    placed.update(dict.fromkeys(path, ran_here))
    return ran_here


# An error class can override what the walk below reads, and an override may
# raise or never end, so each is read through BaseException's own descriptor.
_CAUSE, _CONTEXT, _TRACEBACK = (
    BaseException.__dict__[name] for name in ("__cause__", "__context__", "__traceback__")
)
_GROUPED = BaseExceptionGroup.__dict__["exceptions"]


def _frames_of(error: BaseException) -> Iterator[types.FrameType]:
    trace = _TRACEBACK.__get__(error)
    while trace is not None:
        yield trace.tb_frame
        trace = trace.tb_next


def _chained_errors(error: BaseException) -> Iterator[BaseException]:
    """``error``, then each error it was raised from, raised while handling
    or groups, once each: a cleanup that wrapped an error keeps that error's
    frames in its own traceback, out of reach of ``error``'s. Some of them
    may be errors other code raised and still holds."""
    seen: set[int] = set()
    pending: list[BaseException | None] = [error]
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        grouped = _GROUPED.__get__(current) if issubclass(type(current), BaseExceptionGroup) else ()
        pending.extend((_CAUSE.__get__(current), _CONTEXT.__get__(current), *grouped))


_CANCELLATIONS = (("asyncio", "CancelledError"), ("trio", "Cancelled"))
"""Each library's cancellation: the module and the class, by name."""


def _is_cleanup_failure(error: BaseException) -> bool:
    """Whether ``error``, raised while closing what ``effect`` returned, is
    the effect's own cleanup failing: any ``Exception``, or a cancellation.
    ``gate()`` is a plain call that awaits nothing, so no cancellation of the
    caller's task or scope can reach it here; one comes from the cleanup
    itself, such as a cleanup that awaits a cancelled future. Any other
    ``BaseException``, such as ``KeyboardInterrupt`` or ``SystemExit``,
    propagates. A library is looked up, not imported: none of its
    cancellations exists unless the program imported it. The error's own
    type is tested, since its class can override ``__class__``."""
    loaded = ((sys.modules.get(module), name) for module, name in _CANCELLATIONS)
    failures = (getattr(module, name, None) for module, name in loaded)
    return issubclass(type(error), (Exception, *(kind for kind in failures if isinstance(kind, type))))


_LAZY_RETURNED = (
    "gate() with idempotency_key= drops what effect= returns, so effect= must "
    "do its work when called; it returned {kind!r}, "
)
_REJECTED_ONLY_IF = "rejected only if the target shows it did not happen and cannot still happen"
_LAZY_CLOSED = (
    "which gate() closed. effect= may have done work before it returned or "
    "while gate() closed it, and work it handed to a task, a thread or an "
    "executor may still be running, so the key's record stays unknown: settle "
    f"it by what the effect's target shows once that work can have finished, {_REJECTED_ONLY_IF}"
)
# A generator that ignores GeneratorExit runs the rest when it is collected,
# which can be when the caller drops this error: so the settle waits until
# the handler is left and every reference is gone.
_LAZY_MAY_STILL_RUN = (
    "which gate() could not end in full, so some of it may still be running. "
    "effect= may have done work before it returned or while gate() tried to "
    "close it, so the key's record stays unknown: before any settle, make sure "
    "it cannot run (join the thread or await the task that runs it, leave the "
    "handler that caught this error, drop every reference to it, to what it "
    "awaited and to this error, then several times over call gc.collect() and "
    "let a running event loop end what it took over), "
    f"then settle it by what the effect's target shows, {_REJECTED_ONLY_IF}, "
    "while the volume that began the key is open or through the named reconciler"
)


def _lazy_refusal(kind: str, may_still_run: bool) -> TypeError:
    tail = _LAZY_MAY_STILL_RUN if may_still_run else _LAZY_CLOSED
    return TypeError(_LAZY_RETURNED.format(kind=kind) + tail)


def _exits_for(returned: object) -> Callable[[object], _ExitSteps] | None:
    """How to end ``returned``, or ``None`` when it is not lazy. In order: an
    async generator, through its ``aclose()``; a future or a task is not
    lazy, its work is on its way; anything with the coroutine or generator
    protocol, native or not (``coro.__await__()``, ``agen.__anext__()``,
    ``agen.asend()``, a wrapper), by throwing ``GeneratorExit`` into it; any
    other awaitable has nothing here to step, so it cannot be ended."""
    if inspect.isasyncgen(returned):
        return _async_generator_exits
    if _is_future_like(returned):
        return None
    if isinstance(returned, (collections.abc.Coroutine, collections.abc.Generator)):
        return _thrown_exits
    if inspect.isawaitable(returned):
        return _no_exits
    return None


def _is_future_like(returned: object) -> bool:
    """Whether ``returned`` is a future or a task, by the duck type
    ``asyncio.isfuture`` documents, read without importing ``asyncio``."""
    return (
        hasattr(returned.__class__, "_asyncio_future_blocking")
        and returned._asyncio_future_blocking is not None  # type: ignore[attr-defined]
    )


def _no_exits(awaitable: object) -> _ExitSteps:
    """Nothing: an awaitable with only ``__await__`` builds a new iterator
    each time it is awaited, and closing one does not end the object."""
    return iter(())


def _thrown_exits(stepper: object) -> _ExitSteps:
    return itertools.repeat(functools.partial(stepper.throw, GeneratorExit))  # type: ignore[attr-defined]


def _async_generator_exits(stream: object) -> _ExitSteps:
    """The steps of ``stream.aclose()``, which needs no event loop to step:
    its first send raises ``GeneratorExit`` at the ``yield`` the stream is
    suspended at, and each later step throws one at the ``await`` its
    cleanup is suspended at."""
    closing = stream.aclose()  # type: ignore[attr-defined]
    first = functools.partial(closing.send, None)
    return itertools.chain((first,), itertools.repeat(functools.partial(closing.throw, GeneratorExit)))


def _deliver_exits(returned: object, exits: _ExitSteps, watched: _Watched) -> bool:
    """End ``returned`` with up to :data:`_EXIT_DELIVERIES` of ``exits``.

    A cleanup that suspends again gets the next ``GeneratorExit`` there, so
    it ends, without completing, inside this call; work it handed to a task,
    a thread or an executor runs on. Return whether a delivery raised
    ``GeneratorExit``, or ``StopAsyncIteration`` from a step such as
    ``asend()``, rather than ``StopIteration``, which such a step raises
    while the async generator it steps runs on. From a coroutine or a
    generator, or a step that drives one, ``StopAsyncIteration`` is its
    cleanup's own error, so that one propagates. An object still suspended
    after the last delivery, or back where it was after an earlier one
    (:func:`_suspension_point`), ignored ``GeneratorExit``: this raises
    ``RuntimeError``, as ``generator.close()`` does, and the object may still
    run. With no steps at all, nothing was ended.
    """
    ends_in_its_own_errors = type(next(_suspended_chain(returned), None)) in (types.CoroutineType, types.GeneratorType)
    delivered = 0
    kept: list[object] = []
    try:
        seen = {_suspension_point(returned, kept)}
        for deliver in itertools.islice(exits, _EXIT_DELIVERIES):
            delivered += 1
            try:
                deliver()
            except GeneratorExit:
                return True
            except StopAsyncIteration:
                if ends_in_its_own_errors:
                    raise
                return True
            except StopIteration:
                return False
            watched.look_again()
            point = _suspension_point(returned, kept)
            if point and point in seen:
                break
            seen.add(point)
    finally:
        kept.clear()  # an exit among them keeps this frame
    if delivered:
        raise RuntimeError(f"{type(returned).__name__} ignored GeneratorExit")
    return False


def _suspension_point(returned: object, kept: list[object]) -> tuple[object, ...]:
    """Where ``returned`` and each object it is suspended in stopped, and
    which objects each holds there; empty with no native object to read. Back
    at one of these, a cleanup made no progress the gate can see, and another
    ``GeneratorExit`` would most likely repeat its work. What it holds counts
    because a loop that closes one connection after another stops at the same
    place each time. A retry loop that puts a new object in a variable on
    each pass, or waits inside a ``with`` block it entered on that pass (whose
    exit is a new object), looks like that one, so only the bound stops it. A
    loop whose progress is inside an object, such as a pool it empties, is
    stopped here."""
    stops = []
    for step in _suspended_chain(returned):
        if step is not None and (frame := _frame_of(step)) is not None:
            identities = [_identity_of(each, kept) for each in _held_by(step)]
            stops.append((frame.f_code, frame.f_lasti, *identities))
    return tuple(stops)


def _held_by(step: object) -> Iterator[object]:
    """Each object ``step`` refers to, its local variables among them, with
    what a step such as ``asend()`` drives in place of the step. Left out are
    what ``step`` awaits and its frame: a loop that awaits a new coroutine on
    each pass has a new one of both."""
    left_out = {id(_awaited_by(step)), id(_frame_of(step))}
    held = [each for each in _variables_of(step) if id(each) not in left_out]
    return itertools.chain.from_iterable(gc.get_referents(each) if _is_step(each) else [each] for each in held)


_PLAIN_TYPES = (int, float, complex, str, bytes, bool, types.NoneType)
"""Types whose objects refer to nothing, now or later."""


def _identity_of(held: object, kept: list[object]) -> int:
    """A number that stays the same for as long as a cleanup holds ``held``,
    and that no other object it holds later gets.

    Python gives a new object the identity of one that is gone, so what the
    number belongs to goes into ``kept``. That is never ``held`` itself: the
    cleanup may drop it and wait for what that releases, which can be behind
    an ``enumerate()`` or in a list. It is a weak reference, always the same
    one for the same object. An object that takes none, such as a list, gets
    a new number each time, as if the cleanup had made progress. A plain
    value leads to nothing, so it is kept. An error is not, and its number
    can come back: a retry loop that only handles a new error on each pass
    made no progress."""
    if issubclass(type(held), BaseException):
        return id(held)
    stands_for_it = held
    if not any(type(held) is plain for plain in _PLAIN_TYPES):
        try:
            stands_for_it = weakref.ref(held)
        except TypeError:
            stands_for_it = object()
    kept.append(stands_for_it)
    return id(stands_for_it)


def _hold_may_begin(read: _KeyedRead, verdict: "_Verdict") -> bool:
    """Whether a HOLD may send the begin that learns what the key holds.

    Only when the store is sure to find the basis stale -- a move it recorded
    FORWARD in the version or the ownership generation, on the row this read
    was served from -- since a stale basis stores nothing and the key is not
    spent. Any other cause, a move backward, or a read with no registration
    could leave a begin admitted under a HOLD, so none of them sends one.
    """
    comparands = verdict.comparands
    if read.registration is None:
        return False
    if verdict.reason == HOLD_VERSION_MOVED:
        return comparands.current_version is not None and (
            comparands.current_version > comparands.expected_version
        )
    if verdict.reason != HOLD_GRANT_RECLAIMED:
        return False
    expected, current = comparands.expected_generation, comparands.current_generation
    return expected is not None and current is not None and current > expected


def _keyed_hold(volume: "CoherentVolume", read: _KeyedRead, verdict: "_Verdict") -> StaleView:
    """This keyed call's HOLD, naming what the key holds.

    The HOLD always wins: nothing the begin answers or raises runs ``effect``.
    The member is built inside the guard for that reason, unlike on the admit
    path, and the guard is broad because a HOLD must still be raised whatever
    the begin did.
    """
    if not _hold_may_begin(read, verdict):
        held = _held(read.path, verdict.comparands, verdict.reason)
        held.key_state = KEY_STATE_NOT_CHECKED
        return held
    try:
        outcome = read.begin(volume, read.member())
        row = _row_of(outcome, _held_admission_row(outcome))
    except Exception as exc:  # noqa: BLE001 - the HOLD wins over any failure of the begin
        held = _held_in_row(read.path, verdict, _BEGIN_RAISED)
        held.__cause__ = exc
        return held
    held = _held_in_row(read.path, verdict, row)
    held.begin_outcome = outcome
    return held


def _held_admission_row(outcome: "BeginOutcome") -> str:
    """The row of a begin a HOLD sent, were it admitted: whether the store
    keeps a durable record decides where a new key can go."""
    durable = isinstance(outcome, EffectBeginAdmitted) and outcome.durable
    return _ADMITTED_UNDER_HOLD if durable else _ADMITTED_UNDER_HOLD_NOT_DURABLE


def _row_of(outcome: "BeginOutcome", admitted_row: str) -> str:
    """The key-state row of a begin's answer: its refusal reason, or
    ``admitted_row`` for an admission this call could not run under."""
    if isinstance(outcome, EffectBeginAdmitted):
        return admitted_row
    return outcome.reason


# The human half of a HOLD, keyed by the typed reason ``ccs.core.fence``
# already decided. Pure formatting: every entry reads values off the comparands
# and NONE of them re-tests a condition, so the message can never disagree with
# the ``hold_cause`` an agent branches on. The prose is byte-stable by house
# rule (a model's retry loop measurably worsens when deny bytes change between
# attempts), so drift rides the ``expected_*``/``current_*`` attributes.
_HOLD_DETAILS: dict[str, Callable[[FenceComparands], str]] = {
    HOLD_INPUT_VANISHED: lambda c: "vanished",
    HOLD_VERSION_UNCONFIRMED: (
        lambda c: "could not be confirmed (coordinator degraded or unresolved)"
    ),
    HOLD_VERSION_MOVED: lambda c: f"moved to v{c.current_version}",
    # The coordinator refused the re-read because the bytes on disk are not its
    # content at a version that has not moved (#405): a peer's write() whose
    # bytes landed before its commit, a change made outside the coordinator,
    # a commit whose disk write failed, or a write whose commit never reached
    # it (#526). Not "INVALID": the view may still be SHARED, and a reacquire
    # does not clear it.
    HOLD_SPLIT_PAIR: (
        lambda c: (
            "is not on disk as the coordinator records it (a peer's write still "
            "landing, a change made outside the coordinator, a commit whose disk "
            "write failed, or a write whose commit did not reach the coordinator)"
        )
    ),
    # The coordinator REFUSED the re-read (strict mode). A distinct, recoverable
    # answer -- and on the strict path it is how a sweep reclaim actually
    # reaches the client, so folding it into the residual bucket would hide the
    # very case this fence exists for.
    HOLD_READ_DENIED: (
        lambda c: "was denied at re-read by the coordinator (view is INVALID)"
    ),
    # The coordinator records no content hash for this artifact at all, so it
    # cannot vouch that the bytes in hand are the content at the version it
    # reports. Recovery is a fresh read, NOT an operator -- which is exactly why
    # this does not share the residual bucket's prose.
    HOLD_CONTENT_CLAIM_ABSENT: (
        lambda c: (
            "has no recorded content claim at the coordinator (it cannot "
            "vouch that these bytes are the content at this version)"
        )
    ),
    HOLD_GENERATION_UNCONFIRMED: (
        lambda c: (
            "has no confirmed ownership generation (degraded read, an "
            "unconfirmable out-of-band edit, or a coordinator that does not "
            "report generations)"
        )
    ),
    # Version unchanged, both generations confirmed: the grant was reclaimed out
    # from under the decision -- the failure class a version-only check cannot
    # see.
    HOLD_GRANT_RECLAIMED: (
        lambda c: (
            f"had its grant reclaimed (ownership generation "
            f"g{c.expected_generation} -> g{c.current_generation}, version unchanged)"
        )
    ),
    # Both comparands unchanged AND confirmed, yet the re-validate read was
    # served WITHOUT a standing grant: the caller's grant did not stand at the
    # re-validate. The usual cause is a peer write-claim acquire that preempted
    # the caller between capture and fire -- no commit has landed (version
    # unmoved) and trigger="write" deliberately does not bump the ownership
    # epoch, so the pair is structurally blind here; only the grant-state answer
    # on the re-read itself sees it. A grantless re-read with NO peer lands here
    # too (a re-minted identity gating with an earlier read's comparands), so
    # the detail says "typically" rather than asserting a peer the fence never
    # observed.
    HOLD_GRANT_PREEMPTED: (
        lambda c: (
            f"was not under a standing grant at re-validate (version and "
            f"ownership generation g{c.expected_generation} unchanged -- "
            f"typically a peer write-claim preemption)"
        )
    ),
}


#: The recovery a HOLD names, for a reason a reacquire does not clear. Every
#: other reason names :data:`_REACQUIRE_AND_RE_DECIDE`. Byte-stable, like the
#: details above.
_HOLD_RECOVERIES: dict[str, str] = {
    # The wait comes first, as on the read refusal for the same answer: a
    # write() made while a peer's commit is still to land preempts it, or is
    # overwritten when it lands. "About a minute" is the commit-landing bound
    # (#670), the longest a compare-and-swap commit's bytes may take to land.
    HOLD_SPLIT_PAIR: (
        "a peer's write still landing clears by itself, so re-gate for up to "
        "about a minute; only a hold that outlasts that is a change the "
        "coordinator has not recorded: then reacquire() and write() the bytes it "
        "returns, or your merge of them, to record them, then read and re-decide"
    ),
}
_REACQUIRE_AND_RE_DECIDE = "reacquire and re-decide"

#: The instance ``reason`` a HOLD carries where it is not the class's
#: ``stale_view``: a split pair reads ``split_pair`` here as on every read that
#: refuses one (#264, #405), so a caller branching on ``reason`` sees one value
#: for one coordinator answer.
_HOLD_INSTANCE_REASONS: dict[str, str] = {HOLD_SPLIT_PAIR: SPLIT_PAIR_REASON}


def _held(
    path: str | os.PathLike[str],
    comparands: FenceComparands,
    reason: str,
) -> StaleView:
    """Format the HOLD exception for a reason :func:`classify_hold` ALREADY
    decided, carrying the drift and the path.

    A formatter, not a decision: the branch table lives in ``ccs.core.fence``
    so the coordinator route and this wrapper answer with one rule. It names
    the reason's own recovery; :func:`_held_naming` builds the message.
    """
    recovery = _HOLD_RECOVERIES.get(reason, _REACQUIRE_AND_RE_DECIDE)
    return _held_naming(path, _Verdict(comparands, reason), recovery)


def _held_naming(
    path: str | os.PathLike[str], verdict: "_Verdict", recovery: str
) -> StaleView:
    """The HOLD :func:`_held` formats, naming ``recovery``: the reason's own
    for every HOLD that sent no begin, a key-state row's for one that did.

    The only branch here is the lookup miss, which fails LOUD — a missing
    entry would otherwise let a newly minted reason reach a caller with no
    message at all, or (worse, on a ``.get(...) or ""`` shape) an empty one
    that reads like nothing is wrong.
    """
    comparands, reason = verdict
    detail_of = _HOLD_DETAILS.get(reason) if reason is not None else None
    if detail_of is None:
        raise AssertionError(
            f"internal: no HOLD message for reason {reason!r} -- "
            "ccs.core.fence.classify_hold returned a reason effect_gate cannot "
            "render; the vocabulary and its formatter have drifted"
        )
    exc = StaleView(
        f"effect held: {_target(path)} {detail_of(comparands)} since it was read at "
        f"v{comparands.expected_version}; effect not fired ({recovery})"
    )
    exc.reason = _HOLD_INSTANCE_REASONS.get(reason, exc.reason)
    exc.expected_version = comparands.expected_version
    exc.current_version = comparands.current_version
    exc.expected_generation = comparands.expected_generation
    exc.current_generation = comparands.current_generation
    exc.hold_cause = reason
    return exc


def _target(path: str | os.PathLike[str]) -> str:
    """The path as a message names it."""
    # A real CoherentVolume rejects a non-PathLike path before gate() runs, but
    # volume is duck-typed at runtime -- never let fspath() mask the HOLD.
    try:
        return os.fspath(path)
    except TypeError:
        return str(path)


# What a keyed call that did not run its effect tells about the key, by the
# begin's refusal reason or by what happened to the begin. ONE table for the
# HOLD and for EffectNotRun, so the two never disagree. The recovery names no
# key, digest, owner or record: those ride the exception's attributes. A HOLD
# that sent no begin has no row: it keeps its own recovery.
_ADMITTED_NOT_DURABLE = "admitted, not durable"
_ADMITTED_UNDER_HOLD = "admitted under a hold"
_ADMITTED_UNDER_HOLD_NOT_DURABLE = "admitted under a hold, not durable"
_BEGIN_RAISED = "begin raised"
_READ_THE_RECORD = "the key already has a record: read it with get_effect_record()"
# This call did not run the effect, but that says nothing of the key's effect:
# a store that admits the key may have lost an earlier attempt that fired. So
# the settle waits on what the effect's target shows, as for any unknown key.
_RECONCILE_AT_THE_TARGET = (
    "may have lost an earlier attempt under it, so look for the effect at its "
    "target, whatever key it went under, before any settle: settle confirmed "
    "if it is there, rejected only if the target shows it did not happen and "
    "cannot still happen, and when you cannot tell, leave the key unknown, do "
    "not run the effect, with a key or without one, on this store or another, "
    "and report the key; the named reconciler settles it when one is named, "
    "this volume otherwise"
)
_HELD_MEMBER_ADMITTED = (
    "this call did not run the effect; a store that admits a held member, such "
    f"as one restored from an older copy, {_RECONCILE_AT_THE_TARGET}; only "
    "after a rejected settle, reacquire, re-decide and use a new key"
)
# A store that admits without a durable record admits every key that way, so a
# new key helps only on another store.
_ON_A_DURABLE_STORE = " on a durable store: every admission here is non-durable"
_KEY_STATE_ROWS: dict[str, tuple[str, str]] = {
    # Nothing was stored, so the key is as fresh as before the call, and the
    # recovery is a plain HOLD's, byte for byte.
    EFFECT_BASIS_STALE_REASON: (KEY_STATE_FRESH, _REACQUIRE_AND_RE_DECIDE),
    EFFECT_OUTCOME_UNKNOWN_REASON: (
        KEY_STATE_RECORDED,
        "an earlier attempt may have run the effect: do not run it under this "
        "key or a new one while the record is unknown; the named reconciler "
        "settles it when one is named, the session that began it otherwise, and "
        "settles it rejected only when the effect did not happen and cannot "
        "still happen",
    ),
    EFFECT_ALREADY_CONFIRMED_REASON: (KEY_STATE_RECORDED, _READ_THE_RECORD),
    EFFECT_KEY_REJECTED_REASON: (KEY_STATE_RECORDED, _READ_THE_RECORD),
    EFFECT_PAYLOAD_MISMATCH_REASON: (KEY_STATE_RECORDED, _READ_THE_RECORD),
    _ADMITTED_NOT_DURABLE: (
        KEY_STATE_RECORDED,
        "this call did not run the effect, because the record would not survive "
        "a coordinator restart; a store that admits the key "
        f"{_RECONCILE_AT_THE_TARGET}; only after a rejected settle, re-decide "
        f"under a new key{_ON_A_DURABLE_STORE}",
    ),
    _ADMITTED_UNDER_HOLD: (KEY_STATE_RECORDED, _HELD_MEMBER_ADMITTED),
    _ADMITTED_UNDER_HOLD_NOT_DURABLE: (
        KEY_STATE_RECORDED,
        f"{_HELD_MEMBER_ADMITTED}{_ON_A_DURABLE_STORE}",
    ),
    _BEGIN_RAISED: (
        KEY_STATE_UNKNOWN,
        "read the key's record with get_effect_record() before using the key "
        "again: no record means the key is fresh, and an unknown one must not "
        "be run again under any key",
    ),
}


def _key_state_row(row: str) -> tuple[str, str]:
    """``(key_state, recovery)`` for a row; a miss fails LOUD, like
    :func:`_held`'s, rather than reaching a caller with no recovery."""
    found = _KEY_STATE_ROWS.get(row)
    if found is None:
        raise AssertionError(
            f"internal: no key state for the begin answer {row!r} -- the begin "
            "refusal vocabulary and effect_gate's table have drifted"
        )
    return found


def _held_in_row(path: str | os.PathLike[str], verdict: "_Verdict", row: str) -> StaleView:
    """A HOLD that sent a begin: the HOLD's own detail, the row's recovery."""
    key_state, recovery = _key_state_row(row)
    held = _held_naming(path, verdict, recovery)
    held.key_state = key_state
    return held


def _not_run(
    path: str | os.PathLike[str], row: str, outcome: "BeginOutcome | None"
) -> EffectNotRun:
    """The :class:`EffectNotRun` for a begin that did not admit a durable
    record, or that raised (``outcome`` ``None``)."""
    key_state, recovery = _key_state_row(row)
    exc = EffectNotRun(f"effect not run: {_target(path)} ({recovery})")
    exc.key_state = key_state
    exc.begin_outcome = outcome
    exc.record = None if outcome is None else outcome.record
    return exc


#: The two answers the fence's third leg is MADE of: whether the coordinator
#: REFUSED the re-validate read, and whether it served that read without a
#: standing grant. A volume REPORTS both on its last read and the fence cannot
#: derive either from the ``(version, owner_generation)`` pair -- which is
#: precisely why a peer's write-claim preemption is invisible without them.
_GRANT_STATE_FLAGS: tuple[str, str] = ("_last_read_denied", "_last_read_stale")


def _require_grant_state(volume: "CoherentVolume") -> None:
    """Refuse a volume that cannot report the grant state of its last read.

    These two were once read through a defaulting accessor, justified as
    compatibility for duck-typed volumes that predated the flags. That
    allowance is WITHDRAWN: an absent flag is indistinguishable from an
    affirmative "nothing was wrong", so it did not degrade the fence, it
    silently DELETED a leg -- the one that catches a peer's pessimistic
    write-acquire, which moves NEITHER comparand. ``CoherentVolume`` declares
    both in its class body, so every real instance carries them from
    construction and nothing shipped reaches this raise.

    Typed INSIDE the coherence hierarchy on purpose, and that -- not the
    requirement itself -- is the compatibility that matters here: a bare
    ``AttributeError`` from reading the flag directly, or the ``TypeError`` a
    missing :class:`~ccs.core.types.FenceComparands` keyword would raise, is
    catchable as neither :class:`~ccs.core.exceptions.StaleView` nor its base
    :class:`~ccs.core.exceptions.CoherenceError`, so a caller that catches a
    HOLD today (``ccs.mcp.server`` catches the base around :func:`check_fence`)
    would CRASH where it used to hold. It is deliberately NOT a ``StaleView``
    either: re-reading cannot supply a flag the volume never declares, so the
    retryable ``stale_view`` recovery would send a cooperating agent into a
    reacquire loop that can never clear.

    Raises:
        InvariantViolationError: the volume reports neither flag, or only one
            of the two -- a half-equipped volume keeps the deny leg and loses
            the preemption leg, which is the same fail-open wearing one flag.
    """
    missing = [name for name in _GRANT_STATE_FLAGS if not hasattr(volume, name)]
    if missing:
        raise InvariantViolationError(
            f"{type(volume).__name__} cannot report the grant state of its "
            f"reads (missing {', '.join(missing)}), so the effect fence cannot "
            "see a write-claim preemption -- which moves neither the version "
            "nor the ownership generation. Declare both flags and set them on "
            "every read_with_version_generation()"
        )


def check_fence(
    volume: "CoherentVolume",
    path: str | os.PathLike[str],
    *,
    expected_version: int,
    expected_generation: int | None,
) -> None:
    """Re-validate a comparand the caller captured earlier; raise
    :class:`~ccs.core.exceptions.StaleView` (a HOLD) unless the input is
    provably unchanged AND still under the grant it was read from.

    This is the pull-based half of :func:`gate` -- the same check, for callers
    whose decision step happens somewhere this process cannot reach with a
    callable: an agent that read through one tool call, reasoned, and is about
    to dispatch an irreversible effect through another (the ``swg_gate`` MCP
    tool is exactly that shape). Such a caller holds ``(expected_version,
    expected_generation)`` from the earlier read and pulls a verdict here
    immediately before dispatching.

    Returns None when the effect may proceed; raises otherwise -- including when
    either comparand is UNCONFIRMED, since firing on something the coordinator
    never confirmed is precisely what this layer exists to prevent, and when
    the re-read itself was served WITHOUT a standing grant (a stale-status
    re-grant), since a peer's write-claim preemption moves neither comparand. Same honest
    boundary as :func:`gate`: the verdict is true as of THIS check, and the
    caller's dispatch still follows it.

    A volume that cannot report the grant state of its reads is refused before
    the re-validate read even runs (:func:`_require_grant_state`) -- typed
    inside the coherence hierarchy, so a caller that catches a HOLD catches
    this too rather than crashing on a bare ``AttributeError``.
    """
    comparands, reason = _fence_verdict(volume, path, (expected_version, expected_generation))
    if reason is not None:
        raise _held(path, comparands, reason)


class _Verdict(NamedTuple):
    """The fence's answer: the comparands it compared, and the HOLD cause
    :func:`classify_hold` named for them, ``None`` to proceed."""

    comparands: FenceComparands
    reason: str | None


def _fence_verdict(
    volume: "CoherentVolume",
    path: str | os.PathLike[str],
    expected: tuple[int, int | None],
) -> _Verdict:
    """:func:`check_fence`'s re-validate, answered rather than raised, so a
    keyed :func:`gate` can read the direction of a move before it HOLDs."""
    expected_version, expected_generation = expected

    # PRECONDITION, checked before the re-validate read rather than around it:
    # the third leg is built from answers only the volume can give, so a volume
    # that cannot give them fails LOUD here instead of gating on a fabricated
    # "nothing was wrong". Unconditional, so no read path can slip past it.
    _require_grant_state(volume)

    current_version: int | None
    current_generation: int | None
    try:
        # observe=False: this read exists only to COMPARE comparands and its
        # bytes are discarded, so it must not advance the volume's foreign-edit
        # baseline. Otherwise checking freshness would quietly absolve an
        # out-of-band edit the caller never saw, and the caller's next write —
        # which the foreign-edit guard would have denied — would clobber it.
        _, current_version, current_generation = volume.read_with_version_generation(
            path, observe=False
        )
        # Read DIRECTLY, no default: _require_grant_state() above proved both
        # flags exist, and a defaulting accessor is what silently admitted a
        # volume that answers neither question.
        denied = bool(volume._last_read_denied)
        # Whether that refusal said the bytes are not the content at that
        # version (#405). Read with a default, unlike the two flags here: an
        # absent flag can only change WHICH hold (read_denied for split_pair),
        # never turn a hold into a proceed, so a volume that predates it holds
        # exactly as it did.
        split = bool(getattr(volume, "_last_read_split", False))
        # The third leg of the fence: the pair answers "did the value or the
        # epoch move", but a peer's pessimistic write-acquire ends the caller's
        # grant while moving NEITHER (no commit yet, and trigger="write" is
        # outside EPOCH_BUMP_TRIGGERS -- the epoch is per-artifact and cannot
        # even see an S-holder's preemption). The re-validate read itself
        # carries the answer: a stale-status response (warn re-grant or deny)
        # means the grant the decision was read under did NOT stand at this
        # check. A volume that does not report it never reaches here -- the
        # pair-only fallback that allowance produced WAS this leg's absence.
        lapsed = bool(volume._last_read_stale)
    except FileNotFoundError:
        # The input is GONE: the vanish sentinels, and no read to have been
        # refused or served grantless (the stale ``_last_read_*`` flags describe
        # some EARLIER read, never this one). Reported as observations, not as a
        # verdict -- classify_hold still names the HOLD.
        current_version = None
        current_generation = None
        denied = False
        split = False
        lapsed = False

    # ONE classification, shared with the coordinator route: HOLD unless the
    # coordinator CONFIRMED an unchanged (version, generation) pair under a
    # standing grant. Version 0 is the "could not resolve" sentinel (an
    # older/degraded coordinator, or a degrade-mode volume whose read did not
    # fail closed); generation None is its sibling (an older coordinator that
    # predates this release's generation reporting, a strict-mode deny, or a
    # degraded read). Firing on either would act on input the coordinator never
    # confirmed. Treating an unconfirmed comparand as a HOLD keeps the gate
    # fail-closed by construction, independent of the volume's on_error mode --
    # and it is why this wrapper against a pre-fence coordinator HOLDs loudly
    # instead of silently reverting to the generation-blind check.
    comparands = FenceComparands(
        expected_version=expected_version,
        current_version=current_version,
        expected_generation=expected_generation,
        current_generation=current_generation,
        read_refused=denied,
        split_pair=split,
        grant_did_not_stand=lapsed,
        # HONEST LIMIT, in-process: the pre-read wire carries ``hash_differs``
        # (a comparison) and never the coordinator's RECORDED hash, so this
        # client cannot distinguish "the claim matches" from "there is no claim
        # at all" -- both arrive as hash_differs=False. Passing True preserves
        # the shipped verdict rather than HOLDing every gate on a blind spot;
        # the coordinator route, which reads the recorded hash straight off the
        # registry, calls ``coordinator_holds_content_claim`` and passes the
        # real answer. Closing this leg in-process needs an additive wire field,
        # not a client-side guess.
        content_claim_present=True,
    )
    return _Verdict(comparands, classify_hold(comparands))

