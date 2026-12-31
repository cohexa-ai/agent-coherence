# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the keyed ``gate()`` does with an effect that is lazy.

With an ``idempotency_key=``, :func:`ccs.adapters.effect_gate.gate` runs its
effect under a record begun for the key and drops what the effect returns. A
coroutine, a generator or an async generator does its work only when something
steps it, so an effect whose call only builds one would leave a record of work
that never ran. :func:`_refuse_lazy_effect` refuses such an effect before
anything is read. :func:`_run_effect` runs the others, ends a lazy object one
returns, and raises a refusal that says whether some of it may still run.

This module imports neither ``asyncio`` nor any other event loop library.
"""

from __future__ import annotations

import collections
import collections.abc
import contextlib
import functools
import gc
import inspect
import itertools
import sys
import types
import weakref
from typing import Any, AsyncIterator, Callable, Container, Iterator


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

_RUNNING = object()
"""In place of what an object awaits while something runs it."""

# What a running object awaits can be going as it is read, and that crashes
# Python 3.11. A running one has a caller, unless a thread runs its method
# with no Python function around it: then only its running flag tells. That
# of an async generator is set while it waits too, so it is not asked. Python
# lets another thread in between two calls, so each test and its read are one
# expression with no call in it: nothing can start the object after the test.
_SUSPENDED_IN: dict[type, Callable[[Any, types.FrameType], object]] = {
    types.CoroutineType: lambda step, frame: (
        step.cr_await if frame.f_back is None and not step.cr_running else _RUNNING
    ),
    types.GeneratorType: lambda step, frame: (
        step.gi_yieldfrom if frame.f_back is None and not step.gi_running else _RUNNING
    ),
    types.AsyncGeneratorType: lambda step, frame: step.ag_await if frame.f_back is None else _RUNNING,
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
    reference cycle of the gate's own.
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
    under this close are cleared (:func:`_clear_frames_of_the_close`), as far
    as the gate can tell which did. That ends what they hold here rather than
    when the caller drops the error. A close that raised nothing leaves them
    alone, since only other code can still hold them. The close is a function
    of its own because its frame marks what ran under it: an error the
    ``effect`` call raised earlier ran under :func:`_run_effect` too.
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
        return unplaced or watched.may_still_run(exited), close_error
    finally:  # an error's or an interrupt's traceback keeps this frame
        placed.clear()
        del returned, close_error


def _suspended_chain(returned: object) -> Iterator[object]:
    """``returned``, if it is native, then each native object it is suspended
    in, through the steps that drive them. A last ``None`` says that the
    chain goes on and cannot be read: another thread is running the last one,
    a step showed two objects it could drive, or none where it must drive
    one, or the chain came back to an object it had passed, so a step showed
    the wrong one."""
    step, passed = returned, set()
    while _is_native(step):
        if id(step) in passed:
            yield None
            return
        if type(step) in _FRAME_ATTRIBUTES:
            passed.add(id(step))
            yield step
            step = _awaited_by(step)
            if step is _RUNNING:
                yield None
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
    """What ``step`` is suspended in, ``None`` for nothing, or :data:`_RUNNING`."""
    frame = _frame_of(step)
    return None if frame is None else _SUSPENDED_IN[type(step)](step, frame)


def _variables_of(step: object) -> list[object]:
    """What the native ``step`` refers to, its local variables among them,
    with the value of each closure variable in place of its cell."""
    held = gc.get_referents(step)
    cells = [each for each in held if type(each) is types.CellType]
    return [each for each in held if type(each) is not types.CellType] + gc.get_referents(*cells)


def _has_ended(frame: types.FrameType) -> bool:
    """Whether ``frame`` finished. One that can still run belongs to what runs
    it, and shows the garbage collector nothing, not even its code."""
    return any(each is frame.f_code for each in gc.get_referents(frame))


class _Watched:
    """The coroutines, generators and async generators of one close, to be
    asked once it is over which of them have not ended.

    The gate keeps none of them alive, nor the frame of one. Python drops a
    helper once what awaited it moves on, and the rest of the helper's
    cleanup runs there, before its caller's. Held here, it would run after
    its caller's, which may have closed what it needs, or may wait for what
    it releases. So each one is watched through a weak reference.

    A coroutine or a generator that is gone when it is asked can run no
    more: it had ended, or Python ended it as it went. What the last of its
    cleanup awaited then is not seen. An async generator can outlive its
    reference, since an event loop takes over one that is dropped before it
    ended, so one that is gone may still run.
    """

    def __init__(self, returned: object) -> None:
        self._met: dict[weakref.ref[object], bool] = {}
        self._lost_one = False
        self.look_again(returned)
        self._native = bool(self._met)
        # By identity, so that none of them is kept, and with its code, since
        # Python gives the identity of one that went to a new one.
        frames = [_frame_of(step) for step in _suspended_chain(returned) if step is not None]
        self._to_close = {id(frame): frame.f_code for frame in frames if frame is not None}

    def look_again(self, returned: object) -> None:
        """Watch each native object ``returned`` is suspended in now: a
        cleanup can await another one after each delivery."""
        for step in _suspended_chain(returned):
            if step is None:
                self._lost_one = True
            else:
                self._met[weakref.ref(step)] = type(step) is types.AsyncGeneratorType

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
        asked, and one that could not be read may still run. With none to
        ask, as in an ``anext()`` over an iterator of the program's own, only
        a delivery that ``exited`` the object ended it."""
        left = any(is_stream if (step := met()) is None else _frame_of(step) for met, is_stream in self._met.items())
        return bool(left or self._lost_one) or not (self._native or exited)


_ONE_HOLDER = 3
"""What ``sys.getrefcount`` answers for a variable's object that one other
holder refers to: that holder, the variable and the call's own argument."""


def _clear(frames: list[types.FrameType]) -> None:
    """Clear ``frames``, in their order. A ``locals()`` call left a copy of a
    frame's variables, which Python 3.11 and 3.12 empty only when
    ``f_locals`` is read again. That is the dict the call returned, so one
    that something besides its frame refers to is left as it is: the program
    may read it later. The variables of another of ``frames`` do not count,
    nor does the copy of another one, so each is looked at again after the
    next frame, and for as long as emptying one frees another."""
    copied: list[types.FrameType] = []
    for frame in frames:
        with contextlib.suppress(RuntimeError):  # still executing
            frame.clear()
        if _holders_of_its_copy(frame) is not None:
            copied.append(frame)
        while ready := [each for each in copied if _holders_of_its_copy(each) == _ONE_HOLDER]:
            for each in ready:
                each.f_locals  # noqa: B018
            copied = [each for each in copied if each not in ready]


def _holders_of_its_copy(frame: types.FrameType) -> int | None:
    copied = next((each for each in gc.get_referents(frame) if type(each) is dict), None)
    return None if copied is None else sys.getrefcount(copied)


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
        traced = [frame for chained in _chained_errors(error) for frame in reversed([*_frames_of(chained)])]
        for frame in traced:
            unplaced = _place(frame, placed, watched) is None or unplaced
            kept.update(dict.fromkeys(_with_callers(frame, kept)))
        dropped = _as_python_drops_them(kept, traced)
        fresh = [frame for frame in dropped if placed.get(frame) and frame not in done and _has_ended(frame)]
        if not fresh:
            return unplaced
        _clear(fresh)
        done.update(fresh)


def _as_python_drops_them(
    frames: dict[types.FrameType, None], traced: list[types.FrameType]
) -> list[types.FrameType]:
    """``frames`` in the order in which they go when nothing keeps an error:
    from the innermost out through ``traced``, the frames in its traceback
    and in those it chains, and a caller only once no call it made is left.
    What a caller held can wait, as it goes, for what the call held, such as
    a lock."""
    holders = collections.Counter([*traced, *(frame.f_back for frame in frames)])
    dropped = []
    for frame in traced:
        step: types.FrameType | None = frame
        while step is not None and step in frames:
            holders[step] -= 1
            if holders[step]:
                break
            dropped.append(step)
            step = step.f_back
    return dropped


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
_SETTLE_ONLY_AS = (
    "confirmed only if it was applied, rejected only if the target shows it did "
    "not happen and cannot still happen (a search or a list that can lag behind "
    "is no proof); when you cannot tell, leave the key unknown, do not run the "
    "effect under any key, and report the key"
)
_LAZY_CLOSED = (
    "which gate() closed. effect= may have done work before it returned or "
    "while gate() closed it, and work it handed to a task, a thread or an "
    "executor may still be running, so the key's record stays unknown: settle "
    f"it by what the effect's target shows once that work can have finished, {_SETTLE_ONLY_AS}"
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
    "then, while the volume that began the key is open or through the named "
    f"reconciler, settle it by what the effect's target shows, {_SETTLE_ONLY_AS}"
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
            watched.look_again(returned)
            point = _suspension_point(returned, kept)
            if point and point in seen:
                break
            seen.add(point)
    finally:
        kept.clear()  # an interrupt's traceback keeps this frame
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
    loop whose progress is inside an object, such as a pool it empties, or
    whose new object is an error, known by its address alone
    (:func:`_identity_of`), is mostly stopped here."""
    stops = []
    for step in _suspended_chain(returned):
        if step is not None and (frame := _frame_of(step)) is not None:
            identities = [_identity_of(each, kept) for each in _held_by(step)]
            stops.append((frame.f_code, frame.f_lasti, *identities))
    return tuple(stops)


def _held_by(step: object) -> Iterator[object]:
    """Each object ``step`` refers to, its local variables among them, with
    what a step such as ``asend()`` drives in place of the step. Left out are
    what ``step`` awaits, since a loop can await a new coroutine on each pass,
    and its frame, which takes no weak reference and so would look new."""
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
