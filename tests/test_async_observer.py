from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from typing import TYPE_CHECKING

import pytest

from watchdog.events import FileCreatedEvent, FileSystemEvent, FileSystemEventHandler
from watchdog.observers import AsyncFileSystemEventHandler, AsyncObserver, Observer, awatch
from watchdog.observers.api import BaseObserver, EventEmitter, ObservedWatch
from watchdog.observers.async_api import AsyncEventSink
from watchdog.observers.polling import PollingObserver

if TYPE_CHECKING:
    from pathlib import Path

    from watchdog.utils import Seconds


async def _write_until_seen(target: Path, done: asyncio.Event, text: str = "hello") -> None:
    await asyncio.to_thread(target.write_text, text, encoding="utf-8")
    deadline = asyncio.get_running_loop().time() + 5.0
    while not done.is_set():
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TimeoutError
        await asyncio.sleep(min(0.05, remaining))


@pytest.mark.parametrize("discard_pending", [False, True])
def test_sink_bounded_and_waiting(discard_pending: bool) -> None:  # noqa: FBT001
    for bad in (-1, True):
        with pytest.raises(ValueError, match=r"^maxsize must be >= 0, got "):
            AsyncEventSink(maxsize=bad)

    async def run() -> tuple[int, bool]:
        sink = AsyncEventSink(maxsize=2)
        watch = ObservedWatch("/tmp/bounded", recursive=False)
        events = [FileCreatedEvent(f"/tmp/bounded/{i}") for i in range(3)]

        # Producer fills bounded buffer (3rd drops safely) then closes before consumer starts.
        sink.put((events[0], watch))
        sink.put((events[1], watch))
        sink.put((events[2], watch))
        await asyncio.sleep(0)
        sink.close(discard_pending=discard_pending)
        sink.put((events[0], watch))  # ignored after close
        delivered = [item async for item in sink]

        # Fresh sink where consumer is already waiting when close() occurs.
        waiting_sink = AsyncEventSink(maxsize=1)

        async def closer() -> None:
            await asyncio.sleep(0.02)
            waiting_sink.close(discard_pending=discard_pending)

        closer_task = asyncio.create_task(closer())
        waited = [item async for item in waiting_sink]
        await closer_task
        return len(delivered), (waited == [])

    count, waited_empty = asyncio.run(run())
    assert count == (0 if discard_pending else 2)
    assert waited_empty


def test_sink_put_close_race_and_rebind() -> None:
    watch = ObservedWatch("/tmp/race", recursive=False)

    async def run_race() -> tuple[list[str], list[str], bool]:
        sink = AsyncEventSink()
        scheduled: list[str] = []
        first_seen = asyncio.Event()
        orig_enqueue = sink._enqueue_on_loop  # noqa: SLF001

        def spy_enqueue(item: tuple[FileSystemEvent, ObservedWatch], generation: int) -> None:
            scheduled.append(str(item[0].src_path))
            first_seen.set()
            orig_enqueue(item, generation)

        sink._enqueue_on_loop = spy_enqueue  # type: ignore[method-assign]  # noqa: SLF001
        barrier = threading.Barrier(3)

        def producer(offset: int) -> None:
            barrier.wait(timeout=2.0)
            for i in range(30):
                sink.put((FileCreatedEvent(f"/tmp/race/{offset}_{i}"), watch))

        t1 = threading.Thread(target=producer, args=(1,))
        t2 = threading.Thread(target=producer, args=(2,))
        t1.start()
        t2.start()
        barrier.wait(timeout=2.0)
        # Wait until at least one callback is processed before closing mid-race.
        async with asyncio.timeout(5.0):
            await first_seen.wait()
        sink.close(discard_pending=False)
        t1.join(timeout=2.0)
        t2.join(timeout=2.0)
        assert not t1.is_alive()
        assert not t2.is_alive()

        consumed = [str(item[0].src_path) async for item in sink]
        return consumed, scheduled, sink.empty()

    total_consumed = 0
    for _ in range(5):
        consumed, scheduled, is_empty = asyncio.run(run_race())
        assert consumed == scheduled
        assert is_empty
        total_consumed += len(consumed)
    assert total_consumed > 0

    reusable = AsyncEventSink()
    for i in range(2):

        async def use_once(idx: int) -> int:
            reusable.attach_loop(asyncio.get_running_loop())
            reusable.put((FileCreatedEvent(f"/tmp/loop/{idx}"), watch))
            reusable.close()
            return len([item async for item in reusable])

        assert asyncio.run(use_once(i)) == 1

    async def run_stale_generation() -> list[str]:
        reusable.attach_loop(asyncio.get_running_loop())
        reusable.close(discard_pending=True)
        # Re-attach on the same loop before the prior generation's _close_on_loop runs.
        reusable.attach_loop(asyncio.get_running_loop())
        reusable.put((FileCreatedEvent("/tmp/loop/fresh"), watch))
        await asyncio.sleep(0)
        reusable.close(discard_pending=False)
        return [str(item[0].src_path) async for item in reusable]

    assert asyncio.run(run_stale_generation()) == ["/tmp/loop/fresh"]


@pytest.mark.parametrize("observer_cls", [None, PollingObserver])
@pytest.mark.parametrize("fail_hook", ["on_created", "on_any_event"])
def test_observer_handlers(
    tmp_path: Path,
    observer_cls: type[BaseObserver] | None,
    fail_hook: str,
) -> None:
    async def run() -> tuple[int, int, list[Exception]]:
        target = tmp_path / "created.txt"
        async_seen, sync_seen, exc_seen = asyncio.Event(), asyncio.Event(), asyncio.Event()
        errors: list[Exception] = []
        counts = [0, 0]

        class Handler(AsyncFileSystemEventHandler):
            async def on_any_event(self, event: FileSystemEvent) -> None:
                if (
                    fail_hook == "on_any_event"
                    and isinstance(event, FileCreatedEvent)
                    and event.src_path == str(target)
                ):
                    error = "any boom"
                    raise RuntimeError(error)

            async def on_created(self, event: FileSystemEvent) -> None:
                await asyncio.sleep(0)
                if event.src_path == str(target):
                    counts[0] += 1
                    async_seen.set()
                    if fail_hook == "on_created":
                        error = "created boom"
                        raise RuntimeError(error)

            async def on_exception(self, event: FileSystemEvent, exc: Exception) -> None:
                errors.append(exc)
                exc_seen.set()

        class SyncHandler(FileSystemEventHandler):
            def on_created(self, event: FileSystemEvent) -> None:
                if event.src_path == str(target):
                    counts[1] += 1
                    sync_seen.set()

        async with AsyncObserver(observer_cls, timeout=0.05) as observer:
            watch = observer.schedule(Handler(), tmp_path)
            observer.add_handler_for_watch(SyncHandler(), watch)
            await asyncio.sleep(0.05)
            await _write_until_seen(target, exc_seen)
            async with asyncio.timeout(5.0):
                await sync_seen.wait()
                if fail_hook == "on_created":
                    await async_seen.wait()

        return counts[0], counts[1], errors

    async_count, sync_count, errors = asyncio.run(run())
    assert sync_count == 1
    assert len(errors) == 1
    assert isinstance(errors[0], RuntimeError)
    assert async_count == (1 if fail_hook == "on_created" else 0)


def test_single_file_watch(tmp_path: Path) -> None:
    target, sibling = tmp_path / "target.txt", tmp_path / "sibling.txt"
    target.write_text("a", encoding="utf-8")
    sibling.write_text("a", encoding="utf-8")

    async def run() -> list[str]:
        seen: list[str] = []
        done = asyncio.Event()

        class Handler(AsyncFileSystemEventHandler):
            async def on_modified(self, event: FileSystemEvent) -> None:
                if not event.is_directory:
                    seen.append(str(event.src_path))
                    if event.src_path == str(target):
                        done.set()

        async with AsyncObserver(PollingObserver, timeout=0.05) as observer:
            observer.schedule(Handler(), target)
            await asyncio.sleep(0.1)
            await asyncio.to_thread(sibling.write_text, "b", encoding="utf-8")
            await asyncio.sleep(0.15)
            await _write_until_seen(target, done, text="b")

        return seen

    seen = asyncio.run(run())
    assert seen
    assert all(path == str(target) for path in seen)


class _BurstEmitter(EventEmitter):
    def __init__(self, *args: object, **kwargs: object) -> None:
        super().__init__(*args, **kwargs)  # type: ignore[arg-type]
        self._emitted = False

    def queue_events(self, timeout: Seconds) -> None:
        if not self._emitted:
            self._emitted = True
            for i in range(3):
                self.queue_event(FileCreatedEvent(f"{self.watch.path}_{i}"))
        self.stopped_event.wait(timeout)


def test_drain_cancel_and_failure(tmp_path: Path) -> None:
    # 1. Cancelled stop(drain=True) finishes draining and joins captured emitters.
    dispatched: list[str] = []

    async def run_cancel() -> None:
        in_handler = asyncio.Event()
        release = asyncio.Event()

        class SlowHandler(AsyncFileSystemEventHandler):
            async def on_created(self, event: FileSystemEvent) -> None:
                in_handler.set()
                await release.wait()
                dispatched.append(str(event.src_path))

        observer = AsyncObserver(emitter_class=_BurstEmitter, timeout=0.05)
        observer.schedule(SlowHandler(), tmp_path)
        await observer.start()
        emitters = observer.emitters
        assert len(emitters) == 1
        async with asyncio.timeout(5.0):
            await in_handler.wait()

        stop_task = asyncio.create_task(observer.stop(drain=True))
        await asyncio.sleep(0.02)
        stop_task.cancel()
        await asyncio.sleep(0)
        assert not stop_task.done()

        release.set()
        with pytest.raises(asyncio.CancelledError):
            await stop_task
        assert not observer.is_running
        assert all(not e.is_alive() for e in emitters)

    asyncio.run(run_cancel())
    assert len(dispatched) == 3

    # 2. Dispatch failure (BaseException) during drain=True AND prior to stop() both clean up.
    class _DispatchBoom(BaseException):
        pass

    async def run_failure(*, mid_drain: bool) -> None:
        seen = asyncio.Event()
        release = asyncio.Event()

        class BoomHandler(AsyncFileSystemEventHandler):
            async def on_created(self, event: FileSystemEvent) -> None:
                seen.set()
                if mid_drain:
                    await release.wait()
                raise _DispatchBoom

        observer = AsyncObserver(emitter_class=_BurstEmitter, timeout=0.05)
        observer.schedule(BoomHandler(), tmp_path)
        await observer.start()
        emitters = observer.emitters
        async with asyncio.timeout(5.0):
            await seen.wait()
        if mid_drain:
            stop_task = asyncio.create_task(observer.stop(drain=True))
            await asyncio.sleep(0.02)
            release.set()
            with pytest.raises(_DispatchBoom):
                await stop_task
        else:
            with pytest.raises(_DispatchBoom):
                await observer.stop(drain=True)
        assert not observer.is_running
        assert observer.emitters == set()
        assert all(not e.is_alive() for e in emitters)

    asyncio.run(run_failure(mid_drain=True))
    asyncio.run(run_failure(mid_drain=False))


@pytest.mark.parametrize("drain", [False, True])
def test_concurrent_stop_and_handler_self_stop(tmp_path: Path, drain: bool) -> None:  # noqa: FBT001
    async def run() -> None:
        in_handler = asyncio.Event()
        release = asyncio.Event()
        observer = AsyncObserver(emitter_class=_BurstEmitter, timeout=0.05)

        class SelfStopHandler(AsyncFileSystemEventHandler):
            async def on_created(self, event: FileSystemEvent) -> None:
                in_handler.set()
                await release.wait()
                await observer.stop(drain=drain)

        observer.schedule(SelfStopHandler(), tmp_path)
        await observer.start()
        emitters = observer.emitters
        async with asyncio.timeout(5.0):
            await in_handler.wait()

        # External stop() starts holding/transitioning lifecycle state while handler
        # is suspended; releasing the handler causes concurrent stop() from dispatch_task.
        external_stop = asyncio.create_task(observer.stop(drain=drain))
        await asyncio.sleep(0)
        release.set()
        async with asyncio.timeout(5.0):
            await external_stop

        assert not observer.is_running
        assert observer.emitters == set()
        assert all(not e.is_alive() for e in emitters)

    asyncio.run(run())


def test_start_cancel_rollback_no_overlap(tmp_path: Path) -> None:
    allow_start_exit = threading.Event()
    start_finished = threading.Event()
    stop_entered = threading.Event()
    overlap = threading.Event()

    async def run() -> None:
        loop = asyncio.get_running_loop()
        start_entered = asyncio.Event()

        class BlockingStartObserver(BaseObserver):
            def __init__(self, *, timeout: Seconds = 1.0) -> None:
                super().__init__(_BurstEmitter, timeout=timeout)

            def on_thread_start(self) -> None:
                loop.call_soon_threadsafe(start_entered.set)
                allow_start_exit.wait(timeout=5.0)
                if stop_entered.is_set():
                    overlap.set()
                start_finished.set()

            def on_thread_stop(self) -> None:
                stop_entered.set()
                if not start_finished.is_set():
                    overlap.set()
                super().on_thread_stop()

        observer = AsyncObserver(observer_class=BlockingStartObserver, timeout=0.05)
        observer.schedule(AsyncFileSystemEventHandler(), tmp_path)
        start_task = asyncio.create_task(observer.start())
        async with asyncio.timeout(5.0):
            await start_entered.wait()

        start_task.cancel()
        await asyncio.sleep(0.02)
        # Teardown must not begin before on_thread_start() finishes on the worker thread.
        assert not stop_entered.is_set()

        allow_start_exit.set()
        with pytest.raises(asyncio.CancelledError):
            await start_task
        assert stop_entered.is_set()
        assert not overlap.is_set()
        assert not observer.is_running

    asyncio.run(run())


def test_concurrent_start_and_stop_cancellation(tmp_path: Path) -> None:
    allow_start_exit = threading.Event()
    fail_startup = False

    async def run_cancel_waiter() -> None:
        loop = asyncio.get_running_loop()
        start_entered = asyncio.Event()

        class BlockingStartObserver(BaseObserver):
            def __init__(self, *, timeout: Seconds = 1.0) -> None:
                super().__init__(_BurstEmitter, timeout=timeout)

            def on_thread_start(self) -> None:
                loop.call_soon_threadsafe(start_entered.set)
                allow_start_exit.wait(timeout=5.0)
                if fail_startup:
                    error = "init failed"
                    raise OSError(error)
                super().on_thread_start()

        # 1. Same-tick cancellation before _perform_start runs must not wedge STARTING,
        #    and cancelling one concurrent start() caller must let remaining waiters finish.
        obs = AsyncObserver(observer_class=BlockingStartObserver, timeout=0.05)
        pre_cancel = asyncio.create_task(obs.start())
        asyncio.get_running_loop().call_soon(pre_cancel.cancel)
        with pytest.raises(asyncio.CancelledError):
            await pre_cancel
        async with asyncio.timeout(2.0):
            await obs.stop()

        obs.schedule(AsyncFileSystemEventHandler(), tmp_path)
        task_a = asyncio.create_task(obs.start())
        async with asyncio.timeout(5.0):
            await start_entered.wait()

        task_b = asyncio.create_task(obs.start())
        task_stop = asyncio.create_task(obs.stop())
        await asyncio.sleep(0)
        task_a.cancel()
        task_stop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task_a
        with pytest.raises(asyncio.CancelledError):
            await task_stop

        allow_start_exit.set()
        await task_b
        assert obs.is_running
        await obs.stop()

        # 1b. Cancelling one non-draining stop() waiter must not abort sibling waiters.
        handler_entered = asyncio.Event()
        release_handler = asyncio.Event()

        class WaitStopHandler(AsyncFileSystemEventHandler):
            async def on_created(self, event: FileSystemEvent) -> None:
                handler_entered.set()
                await release_handler.wait()

        stop_obs = AsyncObserver(emitter_class=_BurstEmitter, timeout=0.05)
        stop_obs.schedule(WaitStopHandler(), tmp_path)
        await stop_obs.start()
        async with asyncio.timeout(5.0):
            await handler_entered.wait()
        stop_a = asyncio.create_task(stop_obs.stop())
        await asyncio.sleep(0)
        stop_b = asyncio.create_task(stop_obs.stop())
        await asyncio.sleep(0)
        stop_a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stop_a
        release_handler.set()
        async with asyncio.timeout(5.0):
            await stop_b
        assert not stop_obs.is_running

        # 2. Startup failure propagates to all concurrent start() callers without blind retry.
        start_entered.clear()
        allow_start_exit.clear()
        nonlocal fail_startup
        fail_startup = True
        obs.schedule(AsyncFileSystemEventHandler(), tmp_path)
        fail_a = asyncio.create_task(obs.start())
        async with asyncio.timeout(5.0):
            await start_entered.wait()
        fail_b = asyncio.create_task(obs.start())
        await asyncio.sleep(0)
        allow_start_exit.set()
        with pytest.raises(OSError, match="init failed"):
            await fail_a
        with pytest.raises(OSError, match="init failed"):
            await fail_b
        assert not obs.is_running

    asyncio.run(run_cancel_waiter())


def test_lifecycle_restart_and_snapshot(tmp_path: Path) -> None:
    target = tmp_path / "restarted.txt"
    seen = asyncio.Event()

    other_loop = asyncio.new_event_loop()
    try:

        async def wrong_loop() -> None:
            obs = AsyncObserver(PollingObserver, loop=other_loop, timeout=0.05)
            with pytest.raises(
                RuntimeError,
                match=r"^AsyncObserver bound to a specific loop must be started and stopped from that loop$",
            ):
                await obs.start()
            assert not obs.is_running

        asyncio.run(wrong_loop())
    finally:
        other_loop.close()

    async def run() -> None:
        observer = AsyncObserver(PollingObserver, timeout=0.05)

        class Handler(AsyncFileSystemEventHandler):
            async def on_created(self, event: FileSystemEvent) -> None:
                if event.src_path == str(target):
                    seen.set()

        observer.schedule(Handler(), tmp_path)
        snapshot = observer.emitters
        snapshot.clear()
        assert len(observer.emitters) == 1

        await asyncio.gather(observer.start(), observer.start())
        await asyncio.gather(observer.stop(), observer.stop())

        observer.schedule(Handler(), tmp_path)
        await observer.start()
        await asyncio.sleep(0.05)
        await _write_until_seen(target, seen)
        await observer.stop()

    asyncio.run(run())
    assert seen.is_set()


@pytest.mark.parametrize("mode", ["context", "aclosing", "stop_event"])
def test_awatch(tmp_path: Path, mode: str) -> None:
    dir_a, dir_b = tmp_path / "a", tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    expected = {str(dir_a / "one.txt"), str(dir_b / "two.txt")}

    async def run() -> set[str]:
        stop_event = asyncio.Event()
        seen: set[str] = set()
        captured_emitters: set[EventEmitter] = set()

        async def writer() -> None:
            await asyncio.sleep(0.05)
            await asyncio.to_thread((dir_a / "one.txt").write_text, "1", encoding="utf-8")
            await asyncio.to_thread((dir_b / "two.txt").write_text, "2", encoding="utf-8")
            if mode == "stop_event":
                deadline = asyncio.get_running_loop().time() + 5.0
                while not expected.issubset(seen):
                    if asyncio.get_running_loop().time() >= deadline:
                        raise TimeoutError
                    await asyncio.sleep(0.02)
                stop_event.set()

        writer_task = asyncio.create_task(writer())
        try:
            async with asyncio.timeout(5.0):
                if mode == "context":
                    async with awatch(dir_a, dir_b) as events:
                        assert events._observer is not None  # noqa: SLF001
                        captured_emitters = set(events._observer.emitters)  # noqa: SLF001
                        async for event in events:
                            if isinstance(event, FileCreatedEvent):
                                seen.add(str(event.src_path))
                            if expected.issubset(seen):
                                break
                elif mode == "aclosing":
                    async with contextlib.aclosing(awatch(dir_a, dir_b)) as events:
                        async for event in events:
                            if events._observer is not None and not captured_emitters:  # noqa: SLF001
                                captured_emitters = set(events._observer.emitters)  # noqa: SLF001
                            if isinstance(event, FileCreatedEvent):
                                seen.add(str(event.src_path))
                            if expected.issubset(seen):
                                break
                else:
                    async for event in awatch(dir_a, dir_b, stop_event=stop_event):
                        if isinstance(event, FileCreatedEvent):
                            seen.add(str(event.src_path))
        finally:
            await writer_task

        assert all(not emitter.is_alive() for emitter in captured_emitters)
        return seen

    assert expected.issubset(asyncio.run(run()))


def test_awatch_concurrent_aclose(tmp_path: Path) -> None:
    # Verify concurrent anext() calls serialize safely on _WatchAsyncIterator.
    class _TwoEventObserver(BaseObserver):
        def __init__(self, *, timeout: Seconds = 1.0) -> None:
            super().__init__(_BurstEmitter, timeout=timeout)

    async def run_concurrent_anext() -> list[str]:
        async with asyncio.timeout(5.0), awatch(tmp_path, observer_class=_TwoEventObserver, timeout=0.05) as evs:
            e1, e2 = await asyncio.gather(anext(evs), anext(evs))
            return [str(e1.src_path), str(e2.src_path)]

    paths = asyncio.run(run_concurrent_anext())
    assert len(paths) == 2
    assert paths[0] != paths[1]

    allow_close_exit = threading.Event()

    async def run() -> None:
        loop = asyncio.get_running_loop()
        close_entered = asyncio.Event()

        class SlowStopEmitter(EventEmitter):
            def queue_events(self, timeout: Seconds) -> None:
                self.stopped_event.wait(timeout)

            def stop(self) -> None:
                loop.call_soon_threadsafe(close_entered.set)
                allow_close_exit.wait(timeout=5.0)
                super().stop()

        class SlowStopObserver(BaseObserver):
            def __init__(self, *, timeout: Seconds = 1.0) -> None:
                super().__init__(SlowStopEmitter, timeout=timeout)

        stop_event = asyncio.Event()
        evs = awatch(tmp_path, observer_class=SlowStopObserver, stop_event=stop_event, timeout=0.05)
        await evs.__aenter__()
        assert evs._observer is not None  # noqa: SLF001
        emitters = set(evs._observer.emitters)  # noqa: SLF001
        assert len(emitters) == 1

        close_a = asyncio.create_task(evs.aclose())
        async with asyncio.timeout(5.0):
            await close_entered.wait()
        close_b = asyncio.create_task(evs.aclose())
        await asyncio.sleep(0.02)
        # Concurrent second aclose() must wait until the first completes teardown.
        assert not close_b.done()

        # Cancelling one caller propagates CancelledError only after cleanup completes.
        close_a.cancel()
        await asyncio.sleep(0)
        assert not close_a.done()

        allow_close_exit.set()
        await close_b
        with pytest.raises(asyncio.CancelledError):
            await close_a
        assert all(not e.is_alive() for e in emitters)

    asyncio.run(run())


def test_awatch_errors_and_cancels(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="At least one path"):
        awatch()

    monkeypatch.setattr(threading, "excepthook", lambda _args: None)
    good_dir, bad_dir = tmp_path / "good", tmp_path / "bad"
    good_dir.mkdir()
    bad_dir.mkdir()

    class MixedEmitter(EventEmitter):
        def queue_events(self, timeout: Seconds) -> None:
            if self.watch.path == str(bad_dir):
                time.sleep(0.02)
                error = "simulated emitter failure"
                raise OSError(error)
            self.stopped_event.wait(timeout)

    class MixedObserver(BaseObserver):
        def __init__(self, *, timeout: Seconds = 1.0) -> None:
            super().__init__(MixedEmitter, timeout=timeout)

    async def run_multi_error() -> None:
        async with asyncio.timeout(5.0), awatch(good_dir, bad_dir, observer_class=MixedObserver, timeout=0.05) as evs:
            assert evs._observer is not None  # noqa: SLF001
            emitters = set(evs._observer.emitters)  # noqa: SLF001
            assert len(emitters) == 2
            try:
                async for _event in evs:
                    pass
            finally:
                await evs.aclose()
                assert all(not e.is_alive() for e in emitters)

    with pytest.raises(OSError, match="simulated emitter failure"):
        asyncio.run(run_multi_error())

    started_emitters: list[EventEmitter] = []

    class FailStartEmitter(EventEmitter):
        def start(self) -> None:
            # BaseObserver._emitters is an unordered set; fail on the second emitter
            # started rather than matching a path name so rollback is always exercised.
            if started_emitters:
                error = "startup boom"
                raise RuntimeError(error)
            started_emitters.append(self)
            super().start()

        def queue_events(self, timeout: Seconds) -> None:
            self.stopped_event.wait(timeout)

    class FailStartObserver(BaseObserver):
        def __init__(self, *, timeout: Seconds = 1.0) -> None:
            super().__init__(FailStartEmitter, timeout=timeout)

    async def run_startup_failure() -> None:
        # Startup failure on a later emitter must roll back earlier started emitters
        # without deadlocking between _start_task and _close_task.
        evs = awatch(good_dir, bad_dir, observer_class=FailStartObserver, timeout=0.05)
        async with asyncio.timeout(5.0):
            with pytest.raises(RuntimeError, match=r"^startup boom$"):
                await evs.__aenter__()
            await evs.aclose()

    asyncio.run(run_startup_failure())
    assert len(started_emitters) == 1
    assert not started_emitters[0].is_alive()

    async def run_cancels() -> None:
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(0.06):
                async for _event in awatch(tmp_path, observer_class=Observer, timeout=0.05):
                    pass

        first = tmp_path / "first.txt"

        async def writer() -> None:
            await asyncio.sleep(0.04)
            await asyncio.to_thread(first.write_text, "x", encoding="utf-8")

        t = asyncio.create_task(writer())
        try:
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0.2):
                    async for _event in awatch(tmp_path, observer_class=PollingObserver, timeout=0.02):
                        pass
        finally:
            await t

    asyncio.run(run_cancels())


@pytest.mark.parametrize("mode", ["recoverable", "unrecoverable", "no-handler"])
def test_async_observer_supervisor_and_errors(caplog: pytest.LogCaptureFixture, mode: str) -> None:
    import logging

    from watchdog.events import EventsLostEvent
    from watchdog.utils.errors import ExceptionSource
    from watchdog.utils.supervisor import EmitterState, RestartPolicy

    lock = threading.Lock()
    attempts = 0

    class ModeEmitter(EventEmitter):
        def queue_events(self, timeout: Seconds) -> None:
            nonlocal attempts
            with lock:
                attempts += 1
                current = attempts
            if mode == "unrecoverable":
                error = PermissionError("denied")
                raise error
            if current == 1:
                raise ConnectionResetError("transient drop")
            self.stopped_event.wait(timeout)

    class ErrorHandler(AsyncFileSystemEventHandler):
        def __init__(self) -> None:
            self.errors: list[tuple[Exception, ExceptionSource, ObservedWatch | None, bool]] = []
            self.lost: list[EventsLostEvent] = []
            self.got_error = asyncio.Event()
            self.got_lost = asyncio.Event()

        async def on_exception(
            self,
            event: FileSystemEvent | None,
            exc: Exception,
            *,
            source: ExceptionSource = ExceptionSource.DISPATCH,
            watch: ObservedWatch | None = None,
            recoverable: bool = True,
        ) -> None:
            self.errors.append((exc, source, watch, recoverable))
            self.got_error.set()

        async def on_events_lost(self, event: EventsLostEvent) -> None:
            self.lost.append(event)
            self.got_lost.set()

    revived_watches: list[ObservedWatch] = []
    revived_event = asyncio.Event()

    class ReviveAsyncObserver(AsyncObserver):
        async def on_emitter_revived(self, watch: ObservedWatch) -> None:
            revived_watches.append(watch)
            revived_event.set()

    async def run() -> None:
        if mode == "no-handler":
            observer = AsyncObserver(emitter_class=_BurstEmitter, timeout=0.05)
            watch = ObservedWatch("/removed", recursive=False)
            await observer._dispatch_emitter_error(watch, RuntimeError("boom"), recoverable=False)  # noqa: SLF001
            return

        policy = (
            RestartPolicy(initial_delay=0.02, max_delay=0.05)
            if mode == "recoverable"
            else RestartPolicy(initial_delay=60.0, max_delay=60.0)
        )
        observer = ReviveAsyncObserver(emitter_class=ModeEmitter, timeout=0.05, restart_policy=policy)
        handler = ErrorHandler()
        watch = observer.schedule(handler, "/async-share")
        await observer.start()
        try:
            async with asyncio.timeout(5.0):
                await handler.got_error.wait()
                if mode == "recoverable":
                    await handler.got_lost.wait()
                    await revived_event.wait()
            assert observer.restart_policy == policy
            assert len(handler.errors) == 1
            assert handler.errors[0][1] is ExceptionSource.EMITTER
            assert handler.errors[0][2] == watch
            assert observer._observer.event_queue.empty()  # noqa: SLF001
            if mode == "recoverable":
                assert revived_watches == [watch]
                assert observer.emitter_states[watch] is EmitterState.RUNNING
                assert observer.is_healthy() is True
                assert handler.errors[0][3] is True
            else:
                assert observer.emitter_states[watch] is EmitterState.FAILED
                assert observer.is_healthy() is False
                assert watch in observer.exceptions
                assert handler.errors[0][3] is False
        finally:
            await observer.stop(drain=True)
        assert not any(t.name == "watchdog-supervisor" for t in threading.enumerate())

        if mode == "recoverable":
            # Restartable after quiescing supervisor.
            observer.schedule(handler, "/async-share-2")
            await observer.start()
            try:
                assert observer.is_healthy() is True
            finally:
                await observer.stop()
            assert not any(t.name == "watchdog-supervisor" for t in threading.enumerate())

    if mode == "no-handler":
        caplog.set_level(logging.ERROR)
    asyncio.run(run())
    if mode == "no-handler":
        assert any("Unhandled emitter error" in rec.message for rec in caplog.records)


@pytest.mark.parametrize("mode", ["revives", "exhausts", "retry-start-fails"])
def test_awatch_restart_policy(tmp_path: Path, mode: str) -> None:
    from watchdog.events import EventsLostEvent
    from watchdog.utils.supervisor import RestartPolicy

    lock = threading.Lock()
    starts = 0
    attempts = 0

    class ModeEmitter(EventEmitter):
        def start(self) -> None:
            nonlocal starts
            with lock:
                starts += 1
                current = starts
            if mode == "retry-start-fails" and current == 2:
                error = PermissionError("denied on retry")
                raise error
            super().start()

        def queue_events(self, timeout: Seconds) -> None:
            nonlocal attempts
            with lock:
                attempts += 1
                current = attempts
            if current == 1 or mode == "retry-start-fails":
                raise ConnectionResetError("transient")
            if mode == "exhausts":
                raise TimeoutError("still failing")
            self.stopped_event.wait(timeout)

    class ModeObserver(BaseObserver):
        def __init__(self, *, timeout: Seconds = 1.0, restart_policy: RestartPolicy | None = None) -> None:
            super().__init__(ModeEmitter, timeout=timeout, restart_policy=restart_policy)

    async def run() -> None:
        policy = RestartPolicy(
            initial_delay=0.01,
            max_delay=0.02,
            max_retries=1 if mode == "exhausts" else 3,
        )
        async with (
            asyncio.timeout(5.0),
            awatch(tmp_path, observer_class=ModeObserver, timeout=0.05, restart_policy=policy) as evs,
        ):
            if mode == "revives":
                event = await evs.__anext__()
                assert isinstance(event, EventsLostEvent)
                assert evs._observer is not None  # noqa: SLF001
                assert evs._observer.event_queue.empty()  # noqa: SLF001
            else:
                async for _event in evs:
                    pass

    if mode == "revives":
        asyncio.run(run())
    elif mode == "exhausts":
        with pytest.raises(TimeoutError, match="still failing"):
            asyncio.run(run())
        with lock:
            assert attempts == 2
    else:
        with pytest.raises(PermissionError, match="denied on retry"):
            asyncio.run(run())
    assert not any(t.name == "watchdog-supervisor" for t in threading.enumerate())
