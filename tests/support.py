"""Helpers for the back-pressure and ordering tests.

These tests are about threads, so they are driven by gates and events rather than
sleeps: a test waits for a condition it can observe, and every wait is bounded. A
regression therefore fails in a bounded time instead of hanging the suite.
"""

from __future__ import annotations

import threading
import time
from typing import Any

from loglyte.sinks import Record, StdoutSink

#: Upper bound on every wait in these tests. Long enough that a loaded CI machine
#: does not fail a correct implementation, short enough that a wrong one fails fast.
TIMEOUT = 5.0


def wait_until(predicate, timeout: float = TIMEOUT, interval: float = 0.002) -> bool:
    """Poll ``predicate`` until it is true or ``timeout`` expires."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


class RecordingSink(StdoutSink):
    """Keeps every record it is given, plus which thread delivered each batch.

    Subclasses ``StdoutSink`` only to inherit a concrete sink; nothing is written
    to the console.
    """

    def __init__(self, level: str = "DEBUG", json_mode: bool = False, **kwargs: Any):
        super().__init__(level, json_mode, **kwargs)
        self._record_lock = threading.Lock()
        self.items: list[Record] = []
        self.batches: list[list[Record]] = []
        self.writer_threads: list[str] = []

    def _on_write(self, items: list[Record]) -> None:
        """Hook for subclasses; runs before the batch is recorded."""

    def write_batch(self, items: list[Record]) -> None:
        self._on_write(items)
        with self._record_lock:
            self.writer_threads.append(threading.current_thread().name)
            self.batches.append(list(items))
            self.items.extend(items)

    @property
    def messages(self) -> list[str]:
        with self._record_lock:
            return [item[3] for item in self.items]

    @property
    def app_messages(self) -> list[str]:
        """Messages excluding loglyte's own notices (overflow warnings)."""
        with self._record_lock:
            return [item[3] for item in self.items if item[2] != "loglyte"]


class GatedSink(RecordingSink):
    """A sink that stalls inside ``write_batch`` until it is released.

    Stands in for a sink doing real work: a network call, an fsync, a gzip
    rotation. ``entered`` reports that a write has started, so a test can wait for
    the dispatcher to be mid-flush without guessing at timings.
    """

    def __init__(self, level: str = "DEBUG", json_mode: bool = False, **kwargs: Any):
        super().__init__(level, json_mode, **kwargs)
        self.entered = threading.Event()
        self.released = threading.Event()

    def _on_write(self, items: list[Record]) -> None:
        self.entered.set()
        # Bounded: a deadlock shows up as a failed assertion, not a hung suite.
        self.released.wait(timeout=TIMEOUT)

    def release(self) -> None:
        self.released.set()


class ExplodingSink(RecordingSink):
    """Always fails, to exercise the retry path."""

    def __init__(self, level: str = "DEBUG", **kwargs: Any):
        super().__init__(level, **kwargs)
        self.calls = 0

    def write_batch(self, items: list[Record]) -> None:
        self.calls += 1
        raise OSError("sink is unavailable")


def run_in_thread(target, *args, name: str = "producer") -> threading.Thread:
    """Start a daemon thread so a blocked producer can never hold up pytest."""
    thread = threading.Thread(target=target, args=args, name=name, daemon=True)
    thread.start()
    return thread
