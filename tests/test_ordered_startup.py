from __future__ import annotations

import os
import threading
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer
from watchdog.observers.polling import PollingObserver
from watchdog.utils.statx import get_entry_sort_times_ns, get_path_birthtime_ns
from watchdog.utils.sync import ScannedEntry, reconcile_startup_events

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    import pytest


class _RecordingHandler(FileSystemEventHandler):
    def __init__(self) -> None:
        super().__init__()
        self.events: list[FileSystemEvent] = []
        self._cond = threading.Condition(threading.Lock())

    def on_any_event(self, event: FileSystemEvent) -> None:
        with self._cond:
            self.events.append(event)
            self._cond.notify_all()

    def wait_for(self, predicate: Callable[[list[FileSystemEvent]], bool], timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while not predicate(self.events):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=remaining)
            return True


def test_topological_chronological_order() -> None:
    root = os.path.normpath(os.path.join(os.sep, "root"))
    f_early = os.path.join(root, "z_first.txt")
    d_mid = os.path.join(root, "a_dir")
    f_child = os.path.join(d_mid, "child.txt")
    f_late = os.path.join(root, "b_last.txt")
    f_unknown = os.path.join(root, "0_vanished.txt")

    # Even though f_child has an earlier timestamp than its parent d_mid (e.g. preserved mtime),
    # topological heap ordering must emit d_mid before f_child while interleaving files & dirs.
    # Entries with unknown timestamps (sort_time_ns=None) sort after timestamped entries by path.
    scanned = [
        ScannedEntry(f_unknown, is_directory=False, sort_time_ns=None, mtime_ns=None),
        ScannedEntry(f_late, is_directory=False, sort_time_ns=400, mtime_ns=400),
        ScannedEntry(f_child, is_directory=False, sort_time_ns=50, mtime_ns=50),
        ScannedEntry(d_mid, is_directory=True, sort_time_ns=200, mtime_ns=200),
        ScannedEntry(f_early, is_directory=False, sort_time_ns=100, mtime_ns=100),
    ]
    result = reconcile_startup_events(scanned, [], root_path=root, ordered=True)
    assert [e.path for e in result] == [f_early, d_mid, f_child, f_late, f_unknown]


def test_birthtime_and_mtime_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    f = tmp_path / "sample.txt"
    f.write_text("x")
    # Real path returns a non-zero sort timestamp.
    sort_ns, mtime_ns = get_entry_sort_times_ns(str(f))
    assert sort_ns is not None
    assert mtime_ns is not None
    assert sort_ns > 0
    assert mtime_ns > 0

    # When birthtime is unavailable, get_entry_sort_times_ns falls back to st_mtime_ns.
    monkeypatch.setattr("watchdog.utils.statx.get_path_birthtime_ns", lambda *_a, **_k: None)
    fake_st = SimpleNamespace(st_mtime_ns=123_456_789, st_mtime=0.123456789)
    assert get_entry_sort_times_ns(str(f), st=fake_st) == (123_456_789, 123_456_789)  # type: ignore[arg-type]

    # Missing path returns (None, None) without raising.
    assert get_entry_sort_times_ns(str(tmp_path / "missing.txt")) == (None, None)
    assert get_path_birthtime_ns(str(tmp_path / "missing.txt")) is None


def test_ordered_startup_polling_and_native(tmp_path: Path) -> None:
    # Create files with strictly increasing timestamps in reverse-alphabetical names.
    z_first = tmp_path / "z_first.txt"
    a_second = tmp_path / "a_second.txt"
    z_first.write_text("1")
    t1 = get_entry_sort_times_ns(str(z_first))[0]
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        time.sleep(0.02)
        a_second.write_text("2")
        t2 = get_entry_sort_times_ns(str(a_second))[0]
        if t1 is not None and t2 is not None and t2 > t1:
            break
        a_second.unlink()
    assert t1 is not None
    t2_final = get_entry_sort_times_ns(str(a_second))[0]
    assert t2_final is not None
    assert t2_final > t1

    for observer_cls in (PollingObserver, Observer):
        observer = observer_cls(timeout=0.05)
        handler = _RecordingHandler()
        observer.schedule(handler, str(tmp_path), emit_existing=True, ordered_startup=True)
        observer.start()
        try:
            assert handler.wait_for(lambda evs: len([e for e in evs if e.is_synthetic]) >= 2)
            syn = [e.src_path for e in handler.events if e.is_synthetic]
            assert syn == [str(z_first), str(a_second)]
        finally:
            observer.stop()
            observer.join()

    # ordered_startup=True is ignored when emit_existing=False.
    obs_off = PollingObserver(timeout=0.05)
    h_off = _RecordingHandler()
    obs_off.schedule(h_off, str(tmp_path), emit_existing=False, ordered_startup=True)
    obs_off.start()
    try:
        time.sleep(0.1)
        assert h_off.events == []
    finally:
        obs_off.stop()
        obs_off.join()
