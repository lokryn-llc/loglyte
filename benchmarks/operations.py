"""Startup, concurrency, overload, failures and resource measurements.

These groups check their own expected losses and record identity. They are deliberately
separate from throughput microbenchmarks: startup includes process creation and full
buffer memory includes tracemalloc overhead.
"""

from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing
import subprocess
import sys
import threading
import tracemalloc
import warnings
from contextlib import contextmanager
from pathlib import Path

from benchmarks.harness import Case, Group, Run, lines
from loglyte import DispatcherSink, FileSink, logger


class CountingSink(FileSink):
    def __init__(self, path, *, failure=False):
        super().__init__(path, json_mode=True, max_bytes=0)
        self.failure = failure
        self.calls = 0

    def write_batch(self, items):
        self.calls += 1
        if self.failure:
            raise OSError("expected benchmark sink failure")
        super().write_batch(items)


def _queue_case(policy):
    def prepare(path):
        dispatcher = DispatcherSink(
            capacity=128,
            flush_threshold=128,
            flush_interval=0,
            overflow_policy=policy,
            urgent_level=None,
        )
        sink = CountingSink(path)
        dispatcher.sinks = [sink]
        # Hold one deterministic burst until finish; block drains synchronously.
        dispatcher.flush_threshold = 10**9
        return Run(
            lambda i: dispatcher.push("INFO", "burst", "bench", {"item": i}),
            dispatcher.stop,
            metrics=lambda: {
                key: value
                for key, value in dispatcher.health().items()
                if key
                in ("blocked_seconds_total", "dropped_records_total", "peak_buffered_records")
            },
        )

    return Case(
        policy,
        prepare,
        expect=lines() if policy == "block" else lambda n, s: (min(n, 128), min(n, 128) + 1),
        min_records=256,
        allow_drops=policy != "block",
        output_format="json",
    )


def _blocked_writer(path):
    entered, release = threading.Event(), threading.Event()

    class SlowSink(CountingSink):
        def write_batch(self, items):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("benchmark gate was not released")
            super().write_batch(items)

    d = DispatcherSink(capacity=128, flush_threshold=1, flush_interval=60)
    d.sinks = [SlowSink(path)]

    def drive(n):
        d.push("INFO", "first", "bench", {"item": 0})
        if not entered.wait(2):
            raise TimeoutError("writer never entered the sink")
        timer = threading.Timer(0.01, release.set)
        timer.start()
        try:
            for i in range(1, n):
                d.push("INFO", "burst", "bench", {"item": i})
        finally:
            release.set()
            timer.join()

    return Run(
        lambda i: None,
        d.stop,
        drive=drive,
        metrics=lambda: {
            key: d.health()[key]
            for key in ("blocked_seconds_total", "blocked_pushes_total", "dropped_records_total")
        },
    )


def _failure_case(policy):
    def prepare(path):
        dispatcher = DispatcherSink(
            flush_threshold=100,
            flush_interval=0,
            failure_policy=policy,
            retry_attempts=2,
            retry_backoff=0,
            urgent_level=None,
        )
        good, bad = CountingSink(path), CountingSink(path + ".failing", failure=True)
        dispatcher.sinks = [bad, good]
        return Run(
            lambda i: dispatcher.push("INFO", "survives failure", "bench", {"item": i}),
            dispatcher.stop,
            metrics=lambda: {
                "sink_failures": dispatcher.health()["sink_failures"],
                "failed_sink_calls": bad.calls,
            },
        )

    return Case(policy, prepare, min_records=100, allow_failures=True, output_format="json")


def _memory(path):
    d = DispatcherSink(capacity=10_000, flush_threshold=10_000, flush_interval=0, urgent_level=None)
    d.sinks = [CountingSink(path)]
    d.flush_threshold = 10**9
    values = {}

    def drive(n):
        tracemalloc.start()
        try:
            before = tracemalloc.get_traced_memory()[0]
            for i in range(n):
                d.push("INFO", "buffered", "bench", {"item": i})
            current, peak = tracemalloc.get_traced_memory()
            values.update(
                buffer_bytes=current - before,
                peak_bytes=peak - before,
                bytes_per_record=(current - before) / n,
            )
        finally:
            tracemalloc.stop()

    return Run(lambda i: None, d.stop, drive=drive, metrics=lambda: values)


def _startup(library, toml=False):
    def prepare(path):
        def drive(n):
            if toml:
                config = Path(path).with_suffix(".toml")
                config.write_text(
                    '[loglyte]\nflush_interval=0\n[[sinks]]\ntype="file"\npath='
                    + json.dumps(path)
                    + "\nmax_bytes=0\n"
                )
                code = 'import loglyte; loglyte.logger.info("startup"); loglyte.logger.shutdown()'
                import os

                env = {**os.environ, "LOGLYTE_CONFIG": str(config)}
            else:
                code = f"import {library}"
                env = None
            subprocess.run(
                [sys.executable, "-c", code], check=True, capture_output=True, env=env, timeout=30
            )

        return Run(lambda i: None, lambda: None, drive=drive)

    return Case(
        library + (" + TOML + event + shutdown" if toml else " import"),
        prepare,
        expect=lines(1 if toml else 0),
        min_records=1,
        max_records=1,
    )


def _functional(path):
    from loglyte import load_config

    config = Path(path).with_suffix(".toml")
    config.write_text(
        '[loglyte]\nflush_interval=0\ncapture_warnings=true\n[[sinks]]\ntype="file"\npath='
        + json.dumps(path)
        + '\nformat="json"\nrotation_seconds=0\nretention_count=10000\n'
    )
    load_config(config)
    config.unlink()

    @contextmanager
    def warning_scope():
        with warnings.catch_warnings():
            warnings.simplefilter("always")
            yield

    def call(i):
        warnings.warn(f"functional warning {i}", UserWarning, stacklevel=1)

    def finish():
        from loglyte.stdlib import LoglyteHandler, uninstall

        logger.shutdown()
        target = logging.getLogger("py.warnings")
        for handler in list(target.handlers):
            if isinstance(handler, LoglyteHandler):
                uninstall(handler, logger=target)
        logging.captureWarnings(False)

    return Run(call, finish, scope=warning_scope())


def _process_emit(library, path, start, count, shared=None):
    if library == "loglyte":
        from loglyte import configure

        configure(
            [FileSink(path, json_mode=True, process_safe=True, max_bytes=0)], flush_interval=0
        )
        for i in range(start, start + count):
            logger.info("process", item=i)
        logger.shutdown()
    elif library == "loguru-enqueue":
        for i in range(start, start + count):
            shared.info("process", item=i)
        shared.complete()
    else:
        target = logging.getLogger("process-benchmark")
        target.handlers.clear()
        handler = logging.FileHandler(path)
        target.addHandler(handler)
        target.setLevel(logging.INFO)
        for i in range(start, start + count):
            target.info(json.dumps({"item": i}))
        handler.close()
        target.handlers.clear()


def _process_case(library):
    def prepare(path):
        def drive(n):
            ctx = multiprocessing.get_context("spawn")
            shared = None
            if library == "loguru-enqueue":
                from loguru import logger as shared

                shared.remove()
                shared.add(path, enqueue=True, context=ctx, serialize=True)
            processes = []
            try:
                for i in range(4):
                    start, stop = n * i // 4, n * (i + 1) // 4
                    process = ctx.Process(
                        target=_process_emit, args=(library, path, start, stop - start, shared)
                    )
                    process.start()
                    processes.append(process)
                for process in processes:
                    process.join(30)
                    if process.is_alive() or process.exitcode:
                        raise RuntimeError(f"process writer failed: {process.exitcode}")
                if shared is not None:
                    shared.complete()
                    shared.remove()
                rows = [json.loads(line) for line in Path(path).read_text().splitlines()]
                ids = [
                    row["record"]["extra"]["item"] if library == "loguru-enqueue" else row["item"]
                    for row in rows
                ]
                if sorted(ids) != list(range(n)):
                    raise ValueError("process output lost, duplicated or interleaved records")
            finally:
                for process in processes:
                    if process.is_alive():
                        process.terminate()
                        process.join()
                if shared is not None:
                    shared.remove()

        return Run(lambda i: None, lambda: None, drive=drive)

    return Case(library, prepare, min_records=100, max_records=2000, output_format="json")


def _async_requests(path):
    from loglyte import configure

    configure([FileSink(path, json_mode=True, max_bytes=0)], flush_interval=0.01)
    shared = logger.bind(app="async-benchmark")

    async def request(i):
        with shared, logger.bind(request_id=i):
            await asyncio.sleep(0)
            logger.info("request", item=i)

    def drive(n):
        async def run():
            for start in range(0, n, 100):
                await asyncio.gather(*(request(i) for i in range(start, min(n, start + 100))))

        asyncio.run(run())

    def finish():
        logger.shutdown()
        rows = [json.loads(line) for line in Path(path).read_text().splitlines()]
        if any(row["request_id"] != row["item"] or row["app"] != "async-benchmark" for row in rows):
            raise ValueError("async request context leaked")

    return Run(lambda i: None, finish, drive=drive)


def operational_groups():
    def scaling(path):
        d = DispatcherSink(flush_interval=0.01)
        d.sinks = [CountingSink(path)]
        return Run(lambda i: d.push("INFO", "thread scaling", "bench", {"item": i}), d.stop)

    return (
        Group(
            "startup",
            "fresh interpreter import and CLI startup",
            tuple(_startup(lib) for lib in ("logging", "loguru", "structlog", "loglyte"))
            + (_startup("loglyte", True),),
            latency=False,
        ),
        Group(
            "multiprocess",
            "four processes sharing one JSON file",
            tuple(_process_case(lib) for lib in ("stdlib", "loguru-enqueue", "loglyte")),
            latency=False,
        ),
        Group(
            "backpressure",
            "bursts exceeding capacity, expected drops reported",
            tuple(_queue_case(policy) for policy in ("block", "drop_oldest", "drop_newest"))
            + (Case("blocked writer", _blocked_writer, min_records=256, output_format="json"),),
            latency=False,
        ),
        Group(
            "failure-policy",
            "failed sink beside a working sink",
            tuple(_failure_case(policy) for policy in ("continue", "disable", "retry")),
            latency=False,
        ),
        *(
            Group(
                f"threads-{n}",
                f"{n} concurrent producer threads",
                (Case("loglyte", scaling, output_format="json"),),
                threads=n,
                latency=False,
            )
            for n in (1, 2, 4, 8)
        ),
        Group(
            "memory",
            "full 10,000 record buffer with tracemalloc",
            (Case("loglyte", _memory, min_records=10000, max_records=10000),),
            latency=False,
        ),
        Group(
            "functional",
            "TOML, warning capture and time rotation",
            (Case("loglyte", _functional, rotates=True, min_records=5, max_records=20),),
            latency=False,
        ),
        Group(
            "async-web",
            "concurrent request tasks sharing a reusable bind scope",
            (Case("loglyte", _async_requests, output_format="json"),),
            layer="workload",
            latency=False,
        ),
    )
