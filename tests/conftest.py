import pytest

from loglyte.sinks import SINK, DispatcherSink, StdoutSink


class ListSink(StdoutSink):
    """Collects rendered lines in memory instead of writing them anywhere."""

    __slots__ = ("lines",)

    def __init__(self, level: str = "INFO", json_mode: bool = False, **kwargs):
        super().__init__(level, json_mode, **kwargs)
        self.lines: list[str] = []

    def write_batch(self, items):
        payload = self._render(items)
        if payload:
            self.lines.extend(payload.splitlines())


@pytest.fixture
def dispatcher():
    """An isolated dispatcher, so tests never touch the global SINK."""
    d = DispatcherSink(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    yield d
    d.stop(flush=False)


@pytest.fixture
def sink(monkeypatch):
    """Route the module-level SINK used by ContextLogger into a fresh dispatcher."""
    d = DispatcherSink(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    collector = ListSink(level="DEBUG", json_mode=True)
    d.sinks = [collector]

    import loglyte.core

    monkeypatch.setattr(loglyte.core, "SINK", d)
    try:
        yield d, collector
    finally:
        d.stop(flush=False)


@pytest.fixture
def lab():
    """Build dispatchers and gated sinks that are always released and stopped.

    Concurrency tests can leave a producer parked on a full buffer or a worker
    parked inside a sink. Everything built here is torn down in reverse, so one
    failing test cannot leak a blocked thread into the next one.
    """

    class Lab:
        def __init__(self):
            self.dispatchers = []
            self.gates = []

        def dispatcher(self, **kwargs):
            d = DispatcherSink(**kwargs)
            self.dispatchers.append(d)
            return d

        def gate(self, sink):
            self.gates.append(sink)
            return sink

    built = Lab()
    try:
        yield built
    finally:
        for gate in built.gates:
            gate.release()
        for dispatcher in built.dispatchers:
            dispatcher.stop(flush=False, timeout=2)


@pytest.fixture(autouse=True)
def _keep_global_sink_quiet():
    """Stop the real SINK from emitting anything a test happened to leak into it."""
    yield
    SINK._buffer.clear()
    SINK._dropped = 0
