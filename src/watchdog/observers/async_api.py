""":module: watchdog.observers.async_api
:synopsis: Native asyncio observers, handlers, and event-stream helpers.
:author: Prateek Dagar <prateek-dagar>

.. note::
    Native ``asyncio`` support is **experimental** in 7.2. The public API may
    evolve in future releases based on community feedback before being marked
    stable.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import inspect
import logging
import threading
from collections import deque
from typing import TYPE_CHECKING, cast

from watchdog.observers.api import DEFAULT_OBSERVER_TIMEOUT, BaseObserver
from watchdog.utils.errors import ExceptionSource
from watchdog.utils.supervisor import EmitterState

if TYPE_CHECKING:
    import types
    from collections.abc import Iterable, Sequence
    from pathlib import Path
    from typing import Any, Self

    from watchdog.events import (
        DirAttribEvent,
        DirCreatedEvent,
        DirDeletedEvent,
        DirModifiedEvent,
        DirMovedEvent,
        EventsLostEvent,
        FileAttribEvent,
        FileClosedEvent,
        FileClosedNoWriteEvent,
        FileCreatedEvent,
        FileDeletedEvent,
        FileModifiedEvent,
        FileMovedEvent,
        FileOpenedEvent,
        FileSystemEvent,
        FileSystemEventHandler,
    )
    from watchdog.observers import ObserverType
    from watchdog.observers.api import EventEmitter, ObservedWatch
    from watchdog.utils import Seconds
    from watchdog.utils.supervisor import RestartPolicy

logger = logging.getLogger(__name__)

__all__ = [
    "AsyncEventSink",
    "AsyncFileSystemEventHandler",
    "AsyncObserver",
    "awatch",
]


class _SinkState(enum.Enum):
    """Monotonic lifecycle states for :class:`AsyncEventSink`."""

    OPEN = "open"
    CLOSING_DRAIN = "closing_drain"
    CLOSING_DISCARD = "closing_discard"


class _ObserverState(enum.Enum):
    """Lifecycle states for :class:`AsyncObserver` transitions."""

    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"


async def _maybe_await(result: Any) -> None:
    """Await ``result`` if it is awaitable; allow synchronous overrides transparently."""
    if inspect.isawaitable(result):
        await result


async def _await_uninterruptible(fut: asyncio.Future[Any]) -> Any:
    """Wait for ``fut`` to finish even if the caller task is cancelled.

    Caller cancellations are recorded and re-raised only after ``fut`` settles,
    preventing caller cancellation from aborting emitter startup/shutdown or
    drain work.
    """
    cancelled: asyncio.CancelledError | None = None
    while not fut.done():
        try:
            await asyncio.shield(fut)
        except asyncio.CancelledError as exc:
            cancelled = exc
    result = fut.result()
    if cancelled is not None:
        raise cancelled
    return result


async def _await_transition(task: asyncio.Task[None], *, suppress_task_error: bool = False) -> None:
    """Wait for an in-flight lifecycle ``task`` without cancelling it if the caller cancels.

    Unlike ``contextlib.suppress(BaseException)`` around ``asyncio.shield(task)``,
    waiting on an external done callback preserves the caller's own
    ``CancelledError`` while allowing ``task`` to continue undisturbed.
    """
    done_waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    def on_done(_t: asyncio.Task[None]) -> None:
        if not done_waiter.done():
            done_waiter.set_result(None)

    task.add_done_callback(on_done)
    try:
        if not task.done():
            await done_waiter
    finally:
        task.remove_done_callback(on_done)

    if not suppress_task_error:
        await task


def _build_observer(
    observer_class: ObserverType | type[BaseObserver] | None,
    emitter_class: type[EventEmitter] | None,
    timeout: Seconds,
    observer_kwargs: dict[str, Any],
) -> BaseObserver:
    """Construct an unstarted platform :class:`BaseObserver` for external async driving."""
    if observer_class is not None and emitter_class is not None:
        error = "Pass either observer_class or emitter_class, not both"
        raise ValueError(error)
    if emitter_class is not None:
        return BaseObserver(emitter_class, timeout=timeout, **observer_kwargs)
    if observer_class is None:
        from watchdog.observers import _get_observer_cls

        resolved_cls: Any = _get_observer_cls()
    else:
        resolved_cls = observer_class
    return resolved_cls(timeout=timeout, **observer_kwargs)


def _prepare_event_for_watch(observer: BaseObserver, watch: ObservedWatch, event: FileSystemEvent) -> bool:
    """Filter single-file watch mismatches and attach ``watch_path`` consistently."""
    if not observer._should_dispatch_event(watch, event):  # noqa: SLF001
        return False
    cast("Any", event).watch_path = watch.path
    return True


class AsyncEventSink:
    """Thread-safe :class:`~watchdog.observers.api.EventSink` for ``asyncio`` loops.

    Emitter threads deliver ``(event, watch)`` pairs via synchronous :meth:`put`,
    which serializes scheduling onto the attached event loop under a lock so
    every accepted event callback is guaranteed to be ordered strictly before any
    subsequent :meth:`close` callback.

    :param loop:
        Event loop to deliver events onto. If ``None``, captures the current
        running loop if one is active; otherwise call :meth:`attach_loop` before
        starting producers.
    :param maxsize:
        Maximum number of buffered events. ``0`` (default) means unbounded.
        When bounded and full, incoming events are dropped with a warning;
        closing with ``discard_pending=False`` never evicts buffered events.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop | None = None,
        *,
        maxsize: int = 0,
    ) -> None:
        if isinstance(maxsize, bool) or maxsize < 0:
            error = f"maxsize must be >= 0, got {maxsize!r}"
            raise ValueError(error)
        if loop is None:
            with contextlib.suppress(RuntimeError):
                loop = asyncio.get_running_loop()
        self._loop: asyncio.AbstractEventLoop | None = loop
        self._maxsize = maxsize
        self._lock = threading.Lock()
        self._state = _SinkState.OPEN

        # Owned exclusively by the attached event loop thread so _enqueue_on_loop,
        # _close_on_loop, and __anext__ never lose wakeups or require sentinels.
        # _generation ensures stale callbacks queued before attach_loop() are ignored.
        self._generation = 0
        self._buffer: deque[tuple[FileSystemEvent, ObservedWatch]] = deque()
        self._loop_state = _SinkState.OPEN
        self._wakeup: asyncio.Event | None = None

    def _get_or_create_wakeup(self) -> asyncio.Event:
        if self._wakeup is None:
            self._wakeup = asyncio.Event()
        return self._wakeup

    def qsize(self) -> int:
        """Return the number of buffered events queued on the loop.

        Must be called on the attached event loop thread.
        """
        return len(self._buffer)

    def empty(self) -> bool:
        """Return ``True`` if no buffered events are currently waiting.

        Must be called on the attached event loop thread.
        """
        return not self._buffer

    def attach_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Bind or rebind the target event loop before producers start.

        Must be called from the target event loop thread before producers start.
        Clears buffered events and loop-bound wakeup state so restarting starts
        from a clean ``OPEN`` state. If rebinding to a different event loop, the
        previous loop must no longer have pending callbacks targeting this sink.
        """
        with self._lock:
            self._generation += 1
            self._loop = loop
            self._state = _SinkState.OPEN
        self._buffer.clear()
        self._loop_state = _SinkState.OPEN
        self._wakeup = None

    def put(self, item: tuple[FileSystemEvent, ObservedWatch], /) -> None:
        """Schedule delivery of ``(event, watch)`` onto the attached event loop."""
        # Hold self._lock across call_soon_threadsafe so no accepted item can be
        # appended to loop._ready after a concurrent close() schedules _close_on_loop.
        with self._lock:
            if self._state is not _SinkState.OPEN or self._loop is None or self._loop.is_closed():
                return
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._enqueue_on_loop, item, self._generation)

    def _enqueue_on_loop(
        self,
        item: tuple[FileSystemEvent, ObservedWatch],
        generation: int,
    ) -> None:
        with self._lock:
            if generation != self._generation or self._state is _SinkState.CLOSING_DISCARD:
                return
        if self._loop_state is not _SinkState.OPEN:
            return
        if self._maxsize > 0 and len(self._buffer) >= self._maxsize:
            logger.warning("AsyncEventSink buffer is full; dropping event %r", item[0])
            return
        self._buffer.append(item)
        if self._wakeup is not None:
            self._wakeup.set()

    def close(self, *, discard_pending: bool = False) -> None:
        """Stop accepting new events and wake any async consumer.

        :param discard_pending:
            If ``True``, clears queued events immediately before stopping.
            If ``False`` (default), preserves all accepted events so consumers
            drain them before ``StopAsyncIteration``.
        """
        target_state = _SinkState.CLOSING_DISCARD if discard_pending else _SinkState.CLOSING_DRAIN
        with self._lock:
            if self._state is _SinkState.CLOSING_DISCARD or self._state is target_state:
                return
            self._state = target_state
            loop = self._loop
            if loop is None or loop.is_closed():
                self._loop_state = target_state
                return
            # Always marshal via call_soon_threadsafe (even from the loop thread)
            # so any event callback already in loop._ready executes strictly first.
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(self._close_on_loop, target_state, self._generation)

    def _close_on_loop(self, target_state: _SinkState, generation: int) -> None:
        with self._lock:
            if generation != self._generation:
                return
        if self._loop_state is not _SinkState.CLOSING_DISCARD:
            self._loop_state = target_state
        if self._loop_state is _SinkState.CLOSING_DISCARD:
            self._buffer.clear()
        if self._wakeup is not None:
            self._wakeup.set()

    def __aiter__(self) -> Self:
        """Return ``self`` as an async iterator yielding ``(event, watch)`` pairs."""
        return self

    async def __anext__(self) -> tuple[FileSystemEvent, ObservedWatch]:
        """Return the next ``(event, watch)`` pair or stop after sink closure."""
        while True:
            with self._lock:
                discard = self._state is _SinkState.CLOSING_DISCARD
            if discard:
                self._buffer.clear()
                raise StopAsyncIteration
            if self._buffer:
                return self._buffer.popleft()
            if self._loop_state is not _SinkState.OPEN:
                raise StopAsyncIteration

            wakeup = self._get_or_create_wakeup()
            wakeup.clear()
            await wakeup.wait()


class AsyncFileSystemEventHandler:
    """Asyncio-native event handler base class.

    Subclasses may override any ``on_*`` hook as an ``async def`` coroutine
    (or as a synchronous method; both are awaited safely).
    """

    async def dispatch(self, event: FileSystemEvent) -> None:
        """Asynchronously dispatch ``event`` to ``on_any_event`` and ``on_<type>``."""
        try:
            await _maybe_await(self.on_any_event(event))
            await _maybe_await(getattr(self, f"on_{event.event_type}")(event))
        except Exception as exc:
            await _maybe_await(self.on_exception(event, exc))

    async def on_exception(
        self,
        event: FileSystemEvent | None,
        exc: Exception,
        *,
        source: ExceptionSource = ExceptionSource.DISPATCH,
        watch: ObservedWatch | None = None,
        recoverable: bool = True,
    ) -> None:
        """Handle an exception raised while dispatching ``event`` or from an emitter thread."""
        if source is ExceptionSource.EMITTER:
            logger.error("Unhandled emitter error for %r (recoverable=%s)", watch, recoverable, exc_info=exc)
        else:
            logger.error("Error dispatching event %r to handler %r", event, self, exc_info=exc)

    async def on_any_event(self, event: FileSystemEvent) -> None:
        """Called for every event."""

    async def on_moved(self, event: DirMovedEvent | FileMovedEvent) -> None:
        """Called when a file or directory is moved or renamed."""

    async def on_created(self, event: DirCreatedEvent | FileCreatedEvent) -> None:
        """Called when a file or directory is created."""

    async def on_deleted(self, event: DirDeletedEvent | FileDeletedEvent) -> None:
        """Called when a file or directory is deleted."""

    async def on_modified(self, event: DirModifiedEvent | FileModifiedEvent) -> None:
        """Called when a file or directory is modified."""

    async def on_attrib(self, event: DirAttribEvent | FileAttribEvent) -> None:
        """Called when file or directory attributes are modified."""

    async def on_closed(self, event: FileClosedEvent) -> None:
        """Called when a file opened for writing is closed."""

    async def on_closed_no_write(self, event: FileClosedNoWriteEvent) -> None:
        """Called when a file opened without write mode is closed."""

    async def on_opened(self, event: FileOpenedEvent) -> None:
        """Called when a file is opened."""

    async def on_events_lost(self, event: EventsLostEvent) -> None:
        """Called when kernel/buffer overflow caused events to be lost."""


class AsyncObserver:
    """Asyncio-native observer delivering filesystem events directly on an event loop.

    Unlike wrapping synchronous :class:`Observer`, emitter threads push events directly
    to :class:`AsyncEventSink` via ``call_soon_threadsafe`` without spawning a separate
    :class:`~watchdog.observers.api.EventDispatcher` thread. Both
    :class:`AsyncFileSystemEventHandler` and synchronous
    :class:`~watchdog.events.FileSystemEventHandler` subclasses are supported;
    synchronous handler callbacks execute on the event loop thread and must not
    perform blocking I/O.

    Standard ``Exception`` instances from handlers are isolated via
    ``on_exception``; ``BaseException`` (including ``asyncio.CancelledError``)
    aborts event dispatch and tears down emitters rather than being treated as a
    handler failure.

    An ``AsyncObserver`` may be started again after :meth:`stop`. Because stopping
    unschedules all watches, callers must call :meth:`schedule` again before restarting.

    Example::

        class Handler(AsyncFileSystemEventHandler):
            async def on_created(self, event: FileSystemEvent) -> None:
                await process(event.src_path)


        async with AsyncObserver() as observer:
            observer.schedule(Handler(), "src", recursive=True)
            # Keep synchronous handlers non-blocking since they execute on the loop.
            ...

    :param observer_class:
        Platform observer class (such as :class:`~watchdog.observers.Observer` or
        :class:`~watchdog.observers.polling.PollingObserver`). Defaults to the
        platform default :data:`~watchdog.observers.Observer`.
    :param emitter_class:
        Explicit :class:`~watchdog.observers.api.EventEmitter` subclass instead of
        ``observer_class``. Mutually exclusive with ``observer_class``.
    :param timeout:
        Timeout passed to constructed emitters.
    :param loop:
        Event loop to deliver events onto. When specified, :meth:`start` and
        :meth:`stop` must be called from this loop. Defaults to the running loop
        on each :meth:`start`.
    :param observer_kwargs:
        Extra keyword arguments forwarded to the observer/emitter constructor.
    """

    def __init__(
        self,
        observer_class: ObserverType | type[BaseObserver] | None = None,
        *,
        emitter_class: type[EventEmitter] | None = None,
        timeout: Seconds = DEFAULT_OBSERVER_TIMEOUT,
        loop: asyncio.AbstractEventLoop | None = None,
        **observer_kwargs: Any,
    ) -> None:
        self._observer = _build_observer(observer_class, emitter_class, timeout, observer_kwargs)
        self._loop = loop
        self._active_loop: asyncio.AbstractEventLoop | None = None
        self._sink = AsyncEventSink(loop=loop)
        self._state = _ObserverState.STOPPED
        self._start_task: asyncio.Task[None] | None = None
        self._start_waiters = 0
        self._stop_task: asyncio.Task[None] | None = None
        self._stop_waiters = 0
        self._dispatch_task: asyncio.Task[None] | None = None
        self._failed_dispatch_task: asyncio.Task[None] | None = None
        self._caller_cancelled_dispatch = False
        self._control_lock = threading.Lock()
        self._control_tasks: set[asyncio.Task[None]] = set()
        self._observer._set_external_sink(  # noqa: SLF001
            self._sink,
            on_emitter_error=self._handle_emitter_error_from_thread,
            on_emitter_revived=self._handle_emitter_revived_from_thread,
        )

    @property
    def is_running(self) -> bool:
        """Whether the async observer is currently running."""
        return self._state is _ObserverState.RUNNING

    @property
    def restart_policy(self) -> RestartPolicy | None:
        """Current :class:`~watchdog.utils.supervisor.RestartPolicy`, or ``None`` if disabled."""
        return self._observer.restart_policy

    @restart_policy.setter
    def restart_policy(self, policy: RestartPolicy | None) -> None:
        self._observer.restart_policy = policy

    @property
    def exceptions(self) -> dict[ObservedWatch, Exception]:
        """Snapshot of the most recent unhandled emitter exception per watch."""
        return self._observer.exceptions

    @property
    def emitter_states(self) -> dict[ObservedWatch, EmitterState]:
        """Snapshot of the current :class:`~watchdog.utils.supervisor.EmitterState` per watch."""
        return self._observer.emitter_states

    def is_healthy(self) -> bool:
        """Return ``True`` if the async observer and every scheduled emitter are running."""
        states = self.emitter_states
        return self.is_running and all(state is EmitterState.RUNNING for state in states.values())

    async def on_emitter_revived(self, watch: ObservedWatch) -> None:
        """Called on the event loop after a failed or stopped emitter is revived.

        Override as either an ``async def`` or synchronous method to observe
        recoveries. An :class:`~watchdog.events.EventsLostEvent` is delivered
        through the async sink before or alongside this notification.
        """

    def _schedule_control_callback(self, callback: Any, *args: Any, **kwargs: Any) -> bool:
        with self._control_lock:
            loop = self._active_loop
        if loop is None or loop.is_closed():
            return False
        try:
            loop.call_soon_threadsafe(self._spawn_control_task, loop, callback, args, kwargs)
        except RuntimeError:
            return False
        return True

    def _spawn_control_task(
        self,
        loop: asyncio.AbstractEventLoop,
        callback: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> None:
        if self._state is _ObserverState.STOPPED:
            if callback == self._dispatch_emitter_error:
                watch, exc = args
                recoverable = kwargs["recoverable"]
                logger.error("Unhandled emitter error for %r (recoverable=%s)", watch, recoverable, exc_info=exc)
            return
        task = loop.create_task(callback(*args, **kwargs))
        self._control_tasks.add(task)
        task.add_done_callback(self._control_tasks.discard)

    def _handle_emitter_error_from_thread(
        self,
        watch: ObservedWatch,
        exc: Exception,
        recoverable: bool,  # noqa: FBT001
        _will_retry: bool,  # noqa: FBT001
    ) -> None:
        if not self._schedule_control_callback(self._dispatch_emitter_error, watch, exc, recoverable=recoverable):
            logger.error("Unhandled emitter error for %r (recoverable=%s)", watch, recoverable, exc_info=exc)

    def _handle_emitter_revived_from_thread(self, watch: ObservedWatch) -> None:
        self._schedule_control_callback(self._dispatch_emitter_revived, watch)

    async def _dispatch_emitter_error(
        self,
        watch: ObservedWatch,
        exc: Exception,
        *,
        recoverable: bool,
    ) -> None:
        delivered = False
        for handler in self._observer._iter_active_handlers(watch):  # noqa: SLF001
            delivered = True
            try:
                await _maybe_await(
                    cast("Any", handler).on_exception(
                        None,
                        exc,
                        source=ExceptionSource.EMITTER,
                        watch=watch,
                        recoverable=recoverable,
                    )
                )
            except Exception:
                logger.exception("Error in on_exception hook for %r", handler)
        if not delivered:
            logger.error("Unhandled emitter error for %r (recoverable=%s)", watch, recoverable, exc_info=exc)

    async def _dispatch_emitter_revived(self, watch: ObservedWatch) -> None:
        try:
            await _maybe_await(self.on_emitter_revived(watch))
        except Exception:
            logger.exception("Error in on_emitter_revived for %r", watch)

    @property
    def emitters(self) -> set[EventEmitter]:
        """Snapshot set of emitters currently managed by this observer."""
        with self._observer._lock:  # noqa: SLF001
            return set(self._observer.emitters)

    def schedule(
        self,
        event_handler: FileSystemEventHandler | AsyncFileSystemEventHandler,
        path: str | Path,
        *,
        recursive: bool = False,
        event_filter: Iterable[type[FileSystemEvent]] | None = None,
        follow_symlink: bool = False,
    ) -> ObservedWatch:
        """Schedule watching ``path`` and return its :class:`~watchdog.observers.api.ObservedWatch`."""
        return self._observer.schedule(
            cast("FileSystemEventHandler", event_handler),
            path,
            recursive=recursive,
            event_filter=event_filter,
            follow_symlink=follow_symlink,
        )

    def add_handler_for_watch(
        self,
        event_handler: FileSystemEventHandler | AsyncFileSystemEventHandler,
        watch: ObservedWatch,
    ) -> None:
        """Add another handler for an already-scheduled ``watch``."""
        self._observer.add_handler_for_watch(cast("FileSystemEventHandler", event_handler), watch)

    def remove_handler_for_watch(
        self,
        event_handler: FileSystemEventHandler | AsyncFileSystemEventHandler,
        watch: ObservedWatch,
    ) -> None:
        """Remove a handler from ``watch``."""
        self._observer.remove_handler_for_watch(cast("FileSystemEventHandler", event_handler), watch)

    def unschedule(self, watch: ObservedWatch) -> None:
        """Unschedule ``watch`` and stop its emitter."""
        self._observer.unschedule(watch)

    def unschedule_all(self) -> None:
        """Unschedule all watches and detach all associated handlers."""
        self._observer.unschedule_all()

    def _get_target_loop(self) -> asyncio.AbstractEventLoop:
        running_loop = asyncio.get_running_loop()
        if self._loop is not None and running_loop is not self._loop:
            error = "AsyncObserver bound to a specific loop must be started and stopped from that loop"
            raise RuntimeError(error)
        return running_loop

    def _on_start_task_done(self, task: asyncio.Task[None]) -> None:
        if self._start_task is not task:
            return
        self._start_task = None
        if self._state is _ObserverState.STARTING:
            # _perform_start was cancelled before entering its body (no rollback ran),
            # so restore STOPPED invariants immediately to prevent stop() from spinning.
            self._observer._set_externally_managed(active=False)  # noqa: SLF001
            with self._control_lock:
                self._active_loop = None
            self._sink.close(discard_pending=True)
            self._state = _ObserverState.STOPPED

    async def _await_start_task(self, start_task: asyncio.Task[None]) -> None:
        self._start_waiters += 1
        try:
            await _await_transition(start_task)
        except asyncio.CancelledError:
            # Cancel shared startup only if no other uncancelled start() caller remains.
            if self._start_waiters <= 1 and not start_task.done():
                start_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await _await_uninterruptible(start_task)
                self._on_start_task_done(start_task)
            raise
        finally:
            self._start_waiters -= 1

    async def start(self) -> None:
        """Start all scheduled emitters and begin dispatching events on the event loop."""
        loop = self._get_target_loop()
        while True:
            if self._state is _ObserverState.RUNNING:
                logger.warning("AsyncObserver is already running")
                return
            if self._state is _ObserverState.STARTING:
                assert self._start_task is not None
                await self._await_start_task(self._start_task)
                return
            if self._state is _ObserverState.STOPPING:
                assert self._stop_task is not None
                await _await_transition(self._stop_task, suppress_task_error=True)
                continue
            break

        self._sink.attach_loop(loop)
        with self._control_lock:
            self._active_loop = loop
        self._failed_dispatch_task = None
        self._caller_cancelled_dispatch = False
        self._observer._set_draining(draining=False)  # noqa: SLF001
        self._state = _ObserverState.STARTING
        self._observer._set_externally_managed(active=True)  # noqa: SLF001

        start_task = loop.create_task(self._perform_start(loop))
        self._start_task = start_task
        start_task.add_done_callback(self._on_start_task_done)
        await self._await_start_task(start_task)

    async def _perform_start(self, loop: asyncio.AbstractEventLoop) -> None:
        # Keep the worker-thread startup call shielded behind a dedicated task so
        # cancelling a start() caller waits for on_thread_start() to settle before
        # running on_thread_stop() rollback (no startup/teardown overlap).
        worker_task = loop.create_task(asyncio.to_thread(self._observer.on_thread_start))
        try:
            await _await_uninterruptible(worker_task)
        except BaseException:
            self._observer._set_externally_managed(active=False)  # noqa: SLF001
            self._sink.close(discard_pending=True)
            self._state = _ObserverState.STOPPING
            rollback = loop.create_task(self._finalize_stop())
            self._stop_task = rollback
            await _await_uninterruptible(rollback)
            raise
        finally:
            self._start_task = None

        self._dispatch_task = loop.create_task(self._dispatch_loop())
        self._state = _ObserverState.RUNNING

    async def _drain_control_tasks(self) -> None:
        while self._control_tasks:
            pending = list(self._control_tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    async def _finalize_stop(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            await _await_uninterruptible(loop.create_task(asyncio.to_thread(self._teardown_observer)))
            await self._drain_control_tasks()
        finally:
            self._observer._set_draining(draining=False)  # noqa: SLF001
            with self._control_lock:
                self._active_loop = None
            self._stop_task = None
            self._state = _ObserverState.STOPPED

    def _teardown_observer(self) -> None:
        # Quiesce (do not permanently shut down) so AsyncObserver remains restartable.
        self._observer._quiesce_supervisor()  # noqa: SLF001
        self._observer.on_thread_stop()

    async def _await_non_drain_stop(
        self,
        stop_task: asyncio.Task[None],
        wait_task: asyncio.Task[None] | None,
    ) -> None:
        self._stop_waiters += 1
        try:
            await _await_transition(stop_task)
        except asyncio.CancelledError:
            # Only force-cancel the active dispatch handler when the last
            # uncancelled non-draining stop() caller leaves.
            if self._stop_waiters <= 1 and wait_task is not None and not wait_task.done():
                self._caller_cancelled_dispatch = True
                wait_task.cancel()
                await _await_uninterruptible(stop_task)
            raise
        finally:
            self._stop_waiters -= 1

    async def stop(self, *, drain: bool = False) -> None:
        """Stop all emitters and shut down async dispatch.

        Non-draining shutdown (``drain=False``, default) stops accepting new events
        immediately and waits for any currently executing handler coroutine to
        return before tearing down emitters, unless cancelled by the caller.

        :param drain:
            If ``True``, stops and joins all emitters first, dispatches every
            already-queued event to registered handlers (protected from caller
            cancellation), and only then tears down watches and shared OS
            readers before propagating any pending cancellation.
        """
        loop = self._get_target_loop()
        while True:
            if self._state is _ObserverState.STOPPED:
                await self._consume_failed_dispatch_task()
                return
            if self._state is _ObserverState.STARTING:
                # Settle any in-flight startup (and its rollback if cancelled) before stopping.
                assert self._start_task is not None
                await _await_transition(self._start_task, suppress_task_error=True)
                continue
            if self._state is _ObserverState.STOPPING:
                # If a handler inside _dispatch_task calls stop() while an external
                # caller already initiated stopping, return immediately so _dispatch_task
                # can unwind back to the external stop_task instead of deadlocking.
                if asyncio.current_task() is self._dispatch_task:
                    return
                assert self._stop_task is not None
                if drain:
                    self._stop_waiters += 1
                    try:
                        await _await_uninterruptible(self._stop_task)
                    finally:
                        self._stop_waiters -= 1
                else:
                    await self._await_non_drain_stop(self._stop_task, self._dispatch_task)
                await self._consume_failed_dispatch_task()
                return
            break

        dispatch_task = self._dispatch_task
        self._observer._set_externally_managed(active=False)  # noqa: SLF001

        is_self_dispatch = dispatch_task is asyncio.current_task()
        if drain and is_self_dispatch:
            logger.warning("stop(drain=True) called from dispatch task; skipping drain to avoid deadlock")
            drain = False

        # Keep _dispatch_task assigned until teardown clears it so concurrent
        # self-stop calls from a running handler continue to recognize current_task().
        wait_task = None if is_self_dispatch else dispatch_task
        self._observer._set_draining(draining=True)  # noqa: SLF001
        self._state = _ObserverState.STOPPING
        stop_task = loop.create_task(self._perform_stop(wait_task, drain=drain))
        self._stop_task = stop_task

        if drain:
            self._stop_waiters += 1
            try:
                await _await_uninterruptible(stop_task)
            finally:
                self._stop_waiters -= 1
            return

        await self._await_non_drain_stop(stop_task, wait_task)

    async def _consume_failed_dispatch_task(self) -> None:
        failed_task = self._failed_dispatch_task
        if failed_task is not None and failed_task is not asyncio.current_task():
            self._failed_dispatch_task = None
            await failed_task

    async def _perform_stop(self, wait_task: asyncio.Task[None] | None, *, drain: bool) -> None:
        loop = asyncio.get_running_loop()
        try:
            if drain:
                await _await_uninterruptible(loop.create_task(asyncio.to_thread(self._observer._quiesce_supervisor)))  # noqa: SLF001
                with self._observer._lock:  # noqa: SLF001
                    emitters = list(self._observer._emitters)  # noqa: SLF001
                await asyncio.to_thread(self._observer._stop_and_join_emitters, emitters)  # noqa: SLF001
                self._sink.close(discard_pending=False)
            else:
                self._sink.close(discard_pending=True)

            if wait_task is not None:
                try:
                    await wait_task
                except asyncio.CancelledError:
                    if drain or not self._caller_cancelled_dispatch:
                        raise
        finally:
            try:
                await _await_uninterruptible(loop.create_task(asyncio.to_thread(self._teardown_observer)))
                await self._drain_control_tasks()
            finally:
                self._observer._set_draining(draining=False)  # noqa: SLF001
                with self._control_lock:
                    self._active_loop = None
                self._dispatch_task = None
                self._stop_task = None
                self._caller_cancelled_dispatch = False
                self._state = _ObserverState.STOPPED

    async def _dispatch_loop(self) -> None:
        failed = False
        try:
            async for event, watch in self._sink:
                if not _prepare_event_for_watch(self._observer, watch, event):
                    continue
                for handler in self._observer._iter_active_handlers(watch):  # noqa: SLF001
                    try:
                        await _maybe_await(cast("Any", handler).dispatch(event))
                    except Exception:
                        logger.exception("Error dispatching event %r to handler %r", event, handler)
        except BaseException:
            failed = True
            raise
        finally:
            # Mirror EventDispatcher: if dispatch exits unexpectedly (for instance,
            # CancelledError raised inside a handler) while still RUNNING, tear down
            # emitters rather than leaving background OS threads orphaned.
            if self._state is _ObserverState.RUNNING:
                self._observer._set_externally_managed(active=False)  # noqa: SLF001
                self._observer._set_draining(draining=True)  # noqa: SLF001
                self._sink.close(discard_pending=True)
                self._state = _ObserverState.STOPPING
                if failed:
                    self._failed_dispatch_task = self._dispatch_task
                self._dispatch_task = None
                stop_task = asyncio.get_running_loop().create_task(self._finalize_stop())
                self._stop_task = stop_task
                await _await_uninterruptible(stop_task)

    async def __aenter__(self) -> Self:
        """Enter the async context manager, starting the observer if not running."""
        if self._state is not _ObserverState.RUNNING:
            await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: types.TracebackType | None,
    ) -> None:
        """Exit the async context manager and stop all emitters cleanly."""
        await self.stop()


class _WatchAsyncIterator:
    """Async iterator & async context manager returned by :func:`awatch`.

    Streams directly from one :class:`AsyncEventSink` fed by a :class:`BaseObserver`
    without spawning either an :class:`~watchdog.observers.api.EventDispatcher`
    thread or a relay dispatch task.

    This iterator exposes a single shared event stream: concurrent
    ``__anext__()`` calls serialize via an internal lock so each event is yielded
    to at most one caller rather than broadcasted.
    """

    def __init__(
        self,
        paths: Sequence[str | Path],
        *,
        recursive: bool = False,
        event_filter: Iterable[type[FileSystemEvent]] | None = None,
        follow_symlink: bool = False,
        stop_event: asyncio.Event | None = None,
        observer_class: ObserverType | type[BaseObserver] | None = None,
        timeout: Seconds = DEFAULT_OBSERVER_TIMEOUT,
        observer_kwargs: dict[str, Any] | None = None,
    ) -> None:
        self._paths = list(paths)
        self._recursive = recursive
        self._event_filter = event_filter
        self._follow_symlink = follow_symlink
        self._stop_event = stop_event
        self._observer_class = observer_class
        self._timeout = timeout
        self._observer_kwargs = observer_kwargs or {}
        self._sink: AsyncEventSink | None = None
        self._sink_iter: AsyncEventSink | None = None
        self._observer: BaseObserver | None = None
        self._stop_waiter: asyncio.Task[None] | None = None
        self._start_task: asyncio.Task[None] | None = None
        self._close_task: asyncio.Task[None] | None = None
        self._read_lock: asyncio.Lock | None = None
        self._error_lock = threading.Lock()
        self._emitter_error: BaseException | None = None
        self._started = False
        self._closed = False

    def _get_read_lock(self) -> asyncio.Lock:
        if self._read_lock is None:
            self._read_lock = asyncio.Lock()
        return self._read_lock

    async def _ensure_started(self) -> None:
        if self._start_task is not None:
            await _await_transition(self._start_task)
            return
        if self._started:
            return
        loop = asyncio.get_running_loop()
        task = loop.create_task(self._perform_start(loop))
        self._start_task = task
        try:
            await _await_transition(task)
        except asyncio.CancelledError:
            if not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await _await_uninterruptible(task)
            raise
        finally:
            if self._start_task is task:
                self._start_task = None

    async def _perform_start(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._closed:
            return
        sink = AsyncEventSink(loop=loop)
        observer = _build_observer(
            self._observer_class,
            None,
            self._timeout,
            self._observer_kwargs,
        )

        def _record_terminal_error(exc: Exception) -> None:
            with self._error_lock:
                if self._emitter_error is None:
                    self._emitter_error = exc
                    sink.close(discard_pending=False)

        def on_emitter_exit(
            _emitter: EventEmitter,
            exc: Exception | None,
            will_retry: bool,  # noqa: FBT001
        ) -> None:
            if exc is not None and not will_retry:
                _record_terminal_error(exc)

        def on_emitter_error(
            _watch: ObservedWatch,
            exc: Exception,
            _recoverable: bool,  # noqa: FBT001
            will_retry: bool,  # noqa: FBT001
        ) -> None:
            if not will_retry:
                _record_terminal_error(exc)

        observer._set_external_sink(  # noqa: SLF001
            sink,
            on_emitter_exit=on_emitter_exit,
            on_emitter_error=on_emitter_error,
        )
        self._sink = sink
        self._sink_iter = sink.__aiter__()
        self._observer = observer

        # Placeholder handler satisfies BaseObserver.schedule(); events are
        # consumed straight from sink without running EventDispatcher.
        from watchdog.events import FileSystemEventHandler

        noop_handler = FileSystemEventHandler()
        try:
            for path in self._paths:
                observer.schedule(
                    noop_handler,
                    path,
                    recursive=self._recursive,
                    event_filter=self._event_filter,
                    follow_symlink=self._follow_symlink,
                )
            observer._set_externally_managed(active=True)  # noqa: SLF001
            await _await_uninterruptible(loop.create_task(asyncio.to_thread(observer.on_thread_start)))
        except BaseException:
            # Roll back directly instead of awaiting aclose(): _perform_close() awaits
            # _start_task to avoid overlapping teardown with startup, so awaiting
            # aclose() from inside _start_task would deadlock with _close_task.
            self._closed = True
            sink.close(discard_pending=True)
            self._observer = None
            observer._set_externally_managed(active=False)  # noqa: SLF001
            await _await_uninterruptible(loop.create_task(asyncio.to_thread(self._shutdown_observer, observer)))
            raise

        self._started = True
        if self._stop_event is not None and not self._closed:
            self._stop_waiter = loop.create_task(self._wait_for_stop(self._stop_event, sink))

    async def _wait_for_stop(self, stop_event: asyncio.Event, sink: AsyncEventSink) -> None:
        await stop_event.wait()
        sink.close(discard_pending=True)

    def __aiter__(self) -> Self:
        """Return ``self`` as an async iterator yielding :class:`~watchdog.events.FileSystemEvent`."""
        return self

    async def __anext__(self) -> FileSystemEvent:
        """Yield the next matching event, raising any emitter error or stopping on close."""
        async with self._get_read_lock():
            if self._closed:
                raise StopAsyncIteration
            if self._stop_event is not None and self._stop_event.is_set():
                await self.aclose()
                raise StopAsyncIteration
            if not self._started or self._start_task is not None:
                await self._ensure_started()
            if self._closed:
                raise StopAsyncIteration

            assert self._sink_iter is not None
            assert self._observer is not None

            while True:
                try:
                    event, watch = await self._sink_iter.__anext__()
                except StopAsyncIteration:
                    with self._error_lock:
                        err = self._emitter_error
                    await self.aclose()
                    if err is not None:
                        raise err from None
                    raise
                except BaseException:
                    await self.aclose()
                    raise

                if _prepare_event_for_watch(self._observer, watch, event):
                    return event

    async def aclose(self) -> None:
        """Stop watching and wait until all underlying emitter threads terminate."""
        if self._close_task is None:
            self._closed = True
            self._close_task = asyncio.get_running_loop().create_task(self._perform_close())
        await _await_uninterruptible(self._close_task)

    async def _perform_close(self) -> None:
        stop_waiter = self._stop_waiter
        self._stop_waiter = None
        if stop_waiter is not None and not stop_waiter.done():
            stop_waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stop_waiter

        start_task = self._start_task
        if start_task is not None and not start_task.done() and asyncio.current_task() is not start_task:
            with contextlib.suppress(BaseException):
                await _await_uninterruptible(start_task)

        if self._sink is not None:
            self._sink.close(discard_pending=True)

        observer = self._observer
        self._observer = None
        if observer is not None:
            observer._set_externally_managed(active=False)  # noqa: SLF001
            await asyncio.to_thread(self._shutdown_observer, observer)

    @staticmethod
    def _shutdown_observer(observer: BaseObserver) -> None:
        observer._shutdown_supervisor()  # noqa: SLF001
        observer.on_thread_stop()

    async def __aenter__(self) -> Self:
        """Enter the async context manager, starting watches immediately."""
        if not self._closed:
            await self._ensure_started()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: types.TracebackType | None,
    ) -> None:
        """Exit the async context manager and tear down all watches cleanly."""
        await self.aclose()


def awatch(
    *paths: str | Path,
    recursive: bool = False,
    event_filter: Iterable[type[FileSystemEvent]] | None = None,
    follow_symlink: bool = False,
    stop_event: asyncio.Event | None = None,
    observer_class: ObserverType | type[BaseObserver] | None = None,
    timeout: Seconds = DEFAULT_OBSERVER_TIMEOUT,
    **observer_kwargs: Any,
) -> _WatchAsyncIterator:
    """Asynchronously yield :class:`~watchdog.events.FileSystemEvent` instances for ``paths``.

    For early exit (such as ``break`` without setting ``stop_event``), use the
    async context manager form or :func:`contextlib.aclosing` so background
    emitter threads are stopped immediately::

        async with awatch("src", recursive=True) as events:
            async for event in events:
                ...

    Or pass ``stop_event`` to stop a plain ``async for event in awatch(...)`` loop cleanly.

    :raises ValueError:
        If no ``paths`` are provided.
    """
    if not paths:
        error = "At least one path must be provided"
        raise ValueError(error)
    return _WatchAsyncIterator(
        paths,
        recursive=recursive,
        event_filter=event_filter,
        follow_symlink=follow_symlink,
        stop_event=stop_event,
        observer_class=observer_class,
        timeout=timeout,
        observer_kwargs=observer_kwargs,
    )
