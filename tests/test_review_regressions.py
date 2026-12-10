import json
import os
import subprocess
import sys
import textwrap
import warnings

import pytest

from loglyte import logger
from loglyte.context import _LOG_CONTEXT
from loglyte.sinks import DispatcherSink, StdoutSink


class Collector(StdoutSink):
    def __init__(self):
        super().__init__(json_mode=True)
        self.rows = []

    def write_batch(self, items):
        self.rows.extend(json.loads(line) for line in self._render(items).splitlines())


def test_explicit_positional_log_is_preserved():
    @logger
    def operation(value, log=None):
        return log

    supplied = object()
    assert operation(1, supplied) is supplied


def test_scoped_location_keeps_fields(monkeypatch):
    import loglyte.core

    d = DispatcherSink(flush_interval=0)
    collector = Collector()
    d.sinks = [collector]
    monkeypatch.setattr(loglyte.core, "SINK", d)
    try:
        logger.bind(request_id="r1").with_location().info("event")
        d.flush()
        assert collector.rows[0]["request_id"] == "r1"
    finally:
        d.stop()


def test_scope_cleanup_preserves_original_exception_under_warnings_as_errors():
    # Execute on 3.10 to exercise the supported fallback without add_note.
    outer = logger.bind(a=1)
    inner = logger.bind(b=2)
    original = ValueError("application failure")
    token = _LOG_CONTEXT.set(None)
    try:
        outer.__enter__()
        inner.__enter__()
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            try:
                raise original
            except ValueError as exc:
                outer.__exit__(type(exc), exc, exc.__traceback__)
                raise
    except BaseException as observed:
        assert observed is original
    finally:
        _LOG_CONTEXT.reset(token)


@pytest.mark.parametrize("async_", [False, True])
def test_generator_decorators_are_rejected(async_):
    if async_:

        async def generate():
            yield 1
    else:

        def generate():
            yield 1

    with pytest.raises(TypeError, match="generator"):
        logger(generate)


def test_fork_child_does_not_inherit_a_locked_file_sink():
    if not hasattr(os, "fork"):
        pytest.skip("requires fork")
    source = r"""
import os, tempfile, threading
from loglyte import logger, configure, FileSink
entered, release = threading.Event(), threading.Event()
class StalledFile(FileSink):
    def _write_payload(self, payload):
        entered.set()
        release.wait(12)
        super()._write_payload(payload)
with tempfile.TemporaryDirectory() as tmp:
    sink = StalledFile(os.path.join(tmp, 'app.log'))
    configure([sink], flush_threshold=1, flush_interval=0.1)
    logger.info('parent')
    assert entered.wait(2)
    pid = os.fork()
    if pid == 0:
        available = sink._io_lock.acquire(blocking=False)
        os._exit(0 if available else 42)
    _, status = os.waitpid(pid, 0)
    release.set()
    logger.shutdown()
    print('child_exit=' + str(os.waitstatus_to_exitcode(status)))
"""
    proc = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(source)], capture_output=True, text=True, timeout=20
    )
    assert proc.returncode == 0, proc.stderr
    assert "child_exit=0" in proc.stdout, proc.stdout


def test_exc_info_tuple_honors_supplied_traceback(monkeypatch):
    import loglyte.core

    d = DispatcherSink(flush_interval=0)
    collector = Collector()
    d.sinks = [collector]
    monkeypatch.setattr(loglyte.core, "SINK", d)
    try:
        try:
            raise ValueError("source traceback")
        except ValueError as source:
            tb = source.__traceback__
        replacement = RuntimeError("replacement")
        logger.error("failed", exc_info=(RuntimeError, replacement, tb))
        d.flush()
        assert "raise ValueError" in collector.rows[0]["traceback"]
    finally:
        d.stop()


@pytest.mark.parametrize("interval", [0, 60])
def test_flush_timeout_bounds_a_stalled_sink(lab, interval):
    from tests.support import GatedSink

    d = lab.dispatcher(flush_interval=interval, flush_threshold=100)
    gate = lab.gate(GatedSink())
    d.sinks = [gate]
    d.push("INFO", "queued", "test")
    assert d.flush(timeout=0.02) is False
    gate.release()
    assert d.flush(timeout=2) is True
    assert gate.messages == ["queued"]


def test_reconfigure_can_restore_unlimited_backpressure(lab):
    d = lab.dispatcher(flush_interval=0, block_timeout=0.1)
    d.reconfigure(d.sinks, block_timeout=False)
    assert d.block_timeout is None


def test_file_lock_registry_releases_unused_paths():
    import gc

    import loglyte.sinks
    from loglyte.sinks import FileSink

    lock = FileSink._thread_lock("ephemeral.log")
    assert "ephemeral.log" in loglyte.sinks._FILE_LOCKS
    del lock
    gc.collect()
    assert "ephemeral.log" not in loglyte.sinks._FILE_LOCKS


@pytest.mark.parametrize("async_", [False, True])
def test_precomputed_bindings_handle_defaults_varargs_and_kwargs(sink, async_):
    import asyncio

    from loglyte.context import get_context

    if async_:

        async def call(value=3, *args, label="a", log=None, **kwargs):
            return get_context(), log
    else:

        def call(value=3, *args, label="a", log=None, **kwargs):
            return get_context(), log

    decorated = logger(bind=("value", "args", "label", "kwargs"))(call)
    outcome = decorated(4, 5, label="b", other=6)
    fields, injected = asyncio.run(outcome) if async_ else outcome
    assert fields == {
        "value": 4,
        "args": (5,),
        "label": "b",
        "kwargs": {"other": 6},
    }
