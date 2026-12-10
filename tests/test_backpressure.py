"""Back-pressure: what happens when producers outpace the sinks.

Today the logging call that fills the buffer renders and writes the whole batch on
the *caller's* thread, while the background worker sleeps on its timer. A payment
handler therefore pays for a network sink, a gzip rotation or a retry backoff, and
the configured ``overflow_policy`` never engages: producers are simply slowed to the
speed of the slowest sink.

These tests pin the agreed design:

* producers only append and, when needed, wake the worker;
* the worker is the only thread that calls a sink;
* ``block`` is the default policy and loses nothing, with ``block_timeout`` as the
  escape hatch;
* ``urgent_level`` (``ERROR`` by default) wakes the worker for important records
  instead of letting them wait for the timer.
"""

import json
import threading
import time

import pytest

from loglyte.sinks import SINK, DispatcherSink, configure

from .conftest import ListSink
from .support import TIMEOUT, ExplodingSink, GatedSink, RecordingSink, run_in_thread, wait_until

#: A timer long enough that any delivery during a test came from a wake-up, never
#: from the periodic flush.
NEVER = 30.0


# -- the worker does the writing -----------------------------------------------


def test_crossing_the_threshold_does_not_write_on_the_calling_thread(lab):
    """The call that reaches flush_threshold must not render, write, rotate or
    compress the batch. A payment handler cannot afford a sink's latency."""
    d = lab.dispatcher(capacity=1000, flush_threshold=5, flush_interval=NEVER)
    collector = RecordingSink()
    d.sinks = [collector]

    for i in range(5):
        d.push("INFO", f"m{i}", "payments")

    assert wait_until(lambda: len(collector.messages) == 5), "the batch was never delivered"
    assert set(collector.writer_threads) == {"loglyte-flusher"}, (
        f"sinks were called on {set(collector.writer_threads)}, not only the worker"
    )


def test_reaching_the_threshold_wakes_the_worker_instead_of_waiting_for_the_timer(lab):
    """Guard: batching must not cost latency. The threshold has to wake the worker,
    not leave the records until flush_interval expires."""
    d = lab.dispatcher(capacity=1000, flush_threshold=3, flush_interval=NEVER)
    collector = RecordingSink()
    d.sinks = [collector]

    for i in range(3):
        d.push("INFO", f"m{i}", "f")

    assert wait_until(lambda: len(collector.messages) == 3, timeout=2), (
        "records waited for the timer even though the threshold was reached"
    )


def test_a_log_call_returns_while_a_sink_is_stalled(lab):
    """With a stalled sink, a threshold-crossing call used to block for as long as
    the sink took -- measured at 470 ms against a 20 ms sink."""
    d = lab.dispatcher(capacity=1000, flush_threshold=5, flush_interval=NEVER)
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    def produce():
        for i in range(5):
            d.push("INFO", f"m{i}", "payments")

    producer = run_in_thread(produce)
    producer.join(timeout=2)
    assert not producer.is_alive(), "a log call blocked behind a stalled sink"
    assert gate.entered.wait(timeout=TIMEOUT), "the worker never started writing"


def test_many_producers_keep_running_while_the_worker_writes(lab):
    """Every producer past the threshold used to queue on the flush lock, which is
    not fair, so one thread could wait through several other threads' flushes."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=10, flush_interval=NEVER)
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    def produce(worker_id):
        for i in range(200):
            d.push("INFO", f"t{worker_id}-{i}", "payments")

    producers = [run_in_thread(produce, n) for n in range(4)]
    for producer in producers:
        producer.join(timeout=3)
    assert not any(p.is_alive() for p in producers), "producers blocked behind a stalled sink"


def test_retry_backoff_never_sleeps_on_a_producer(lab):
    """failure_policy='retry' sleeps between attempts. That sleep belongs to the
    worker; on a producer it stalls the application and every other producer."""
    d = lab.dispatcher(
        capacity=1000,
        flush_threshold=2,
        flush_interval=NEVER,
        failure_policy="retry",
        retry_attempts=3,
        retry_backoff=0.5,
    )
    d.sinks = [ExplodingSink()]

    started = time.monotonic()
    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(2)])
    producer.join(timeout=1)
    assert not producer.is_alive(), (
        f"the producer was still waiting after {time.monotonic() - started:.2f}s of retry backoff"
    )


def test_an_explicit_flush_is_carried_out_by_the_worker(lab):
    """flush() must hand the batch to the single writer and wait for it, rather
    than become a second writer: two writers are how batches interleave."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=NEVER)
    collector = RecordingSink()
    d.sinks = [collector]

    d.push("INFO", "logged-before-flush", "f")
    d.flush()

    assert collector.messages == ["logged-before-flush"]
    assert set(collector.writer_threads) == {"loglyte-flusher"}


# -- block: the default policy -------------------------------------------------


def test_block_is_the_default_overflow_policy():
    """Blocking is what loglyte already does in practice (producers are throttled
    to sink speed); making it the default makes it honest and lossless."""
    d = DispatcherSink(flush_interval=0)
    assert d.overflow_policy == "block"
    assert d.health()["overflow_policy"] == "block"


def test_block_waits_for_space_and_loses_nothing(lab):
    """The payments case: when the sink cannot keep up, slow the producer down
    rather than drop records or reorder them."""
    d = lab.dispatcher(
        capacity=10,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        overflow_policy="block",
    )
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    produced = []

    def produce():
        for i in range(25):
            d.push("INFO", f"m{i}", "payments")
            produced.append(i)

    producer = run_in_thread(produce)

    assert gate.entered.wait(timeout=TIMEOUT), "a full buffer must wake the worker"
    assert wait_until(lambda: len(produced) >= 10), "producer made no progress at all"
    assert producer.is_alive(), "the producer should be waiting for space, not dropping records"
    assert d.health()["dropped_records_total"] == 0

    gate.release()
    producer.join(timeout=TIMEOUT)
    assert not producer.is_alive(), "the producer was never released"

    d.stop()
    assert gate.app_messages == [f"m{i}" for i in range(25)]
    assert d.health()["dropped_records_total"] == 0


def test_a_full_buffer_drains_without_waiting_for_the_timer(lab):
    """A producer parked on a full buffer must not wait for flush_interval to
    elapse before anything drains; filling the buffer has to wake the worker."""
    d = lab.dispatcher(
        capacity=5,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        overflow_policy="block",
    )
    collector = RecordingSink()
    d.sinks = [collector]

    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(20)])
    producer.join(timeout=TIMEOUT)

    assert not producer.is_alive(), "the worker never drained the full buffer"
    d.stop()
    assert collector.app_messages == [f"m{i}" for i in range(20)]


def test_block_times_out_and_reports_the_drop_instead_of_waiting_forever(lab):
    """A permanently stuck sink must not freeze the application. block_timeout
    bounds the wait; exceeding it drops the newest record and says so."""
    d = lab.dispatcher(
        capacity=5,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        overflow_policy="block",
        block_timeout=0.05,
    )
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(20)])
    producer.join(timeout=TIMEOUT)
    assert not producer.is_alive(), "block_timeout did not bound the wait"
    assert d.health()["dropped_records_total"] > 0

    gate.release()
    d.stop()
    assert any("buffer overflow" in message for message in gate.messages), (
        "a timed-out block must be announced in-band, like any other drop"
    )


def test_block_without_a_worker_flushes_inline_instead_of_deadlocking(lab):
    """With flush_interval=0 there is no worker to drain the buffer, so a blocking
    producer would wait forever. In that mode a full buffer flushes inline."""
    d = lab.dispatcher(
        capacity=10,
        flush_threshold=1_000_000,
        flush_interval=0,
        overflow_policy="block",
    )
    collector = RecordingSink()
    d.sinks = [collector]

    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(50)])
    producer.join(timeout=TIMEOUT)

    assert not producer.is_alive(), "blocking with no worker deadlocked"
    d.flush()
    assert collector.app_messages == [f"m{i}" for i in range(50)]
    assert d.health()["dropped_records_total"] == 0


def test_blocked_producers_are_released_by_shutdown(lab):
    """Shutting down with producers parked on a full buffer must not hang."""
    d = lab.dispatcher(
        capacity=5,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        overflow_policy="block",
    )
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(50)])
    assert gate.entered.wait(timeout=TIMEOUT)

    gate.release()
    d.stop(timeout=TIMEOUT)
    producer.join(timeout=TIMEOUT)
    assert not producer.is_alive(), "a producer stayed blocked across shutdown"


# -- the drop policies still drop ----------------------------------------------


def test_drop_policies_still_drop_when_asked(lab):
    """Guard: 'block' becomes the default, but an application that prefers losing
    records to slowing down keeps exactly the behaviour it has today."""
    d = lab.dispatcher(
        capacity=5,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        overflow_policy="drop_oldest",
    )
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(40)])
    producer.join(timeout=2)

    assert not producer.is_alive(), "drop_oldest must never make a producer wait"
    assert d.health()["dropped_records_total"] > 0, "the stalled sink should have caused drops"


def test_the_overflow_marker_is_placed_where_the_gap_is(lab):
    """drop_newest loses the *end* of the batch, so announcing the loss at the top
    of the batch points at the wrong place. The marker belongs at the gap."""
    d = lab.dispatcher(
        capacity=3,
        flush_threshold=1_000_000,
        flush_interval=0,
        overflow_policy="drop_newest",
    )
    collector = RecordingSink()
    d.sinks = [collector]
    # Same trick as _saturate() in tests/test_dispatcher.py: a threshold nothing can
    # reach stands in for a flush that cannot keep up, without the timing
    # sensitivity of a real stalled sink.
    d.flush_threshold = 10**9

    for i in range(6):
        d.push("INFO", f"m{i}", "f")
    d.flush()

    assert collector.messages[:3] == ["m0", "m1", "m2"]
    assert "buffer overflow" in collector.messages[3], (
        f"the overflow marker is not at the gap: {collector.messages}"
    )


# -- urgent records ------------------------------------------------------------


def test_errors_are_urgent_by_default(lab):
    """Decision: an ERROR should not sit in the buffer for flush_interval and be
    lost if the process is killed. Urgency is on for ERROR and above by default."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=NEVER)
    assert d.urgent_level == "ERROR"

    collector = RecordingSink()
    d.sinks = [collector]
    d.push("ERROR", "payment failed", "payments")

    assert wait_until(lambda: "payment failed" in collector.messages, timeout=2), (
        "an ERROR waited for the timer with the default configuration"
    )


def test_records_below_the_urgent_level_are_still_batched(lab):
    """Urgency must not turn batching off: a WARNING waits for the usual triggers."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=NEVER)
    collector = RecordingSink()
    d.sinks = [collector]

    d.push("WARNING", "card retry", "payments")

    assert not wait_until(lambda: collector.messages, timeout=0.3), (
        "a record below urgent_level was flushed early"
    )


def test_urgent_level_none_turns_early_flushing_off(lab):
    """Throughput-first deployments can opt out and batch every level."""
    d = lab.dispatcher(
        capacity=1000,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        urgent_level=None,
    )
    assert d.urgent_level is None

    collector = RecordingSink()
    d.sinks = [collector]
    d.push("CRITICAL", "payment failed", "payments")

    assert not wait_until(lambda: collector.messages, timeout=0.3), (
        "nothing should be flushed early when urgent_level is None"
    )


def test_without_a_writer_thread_urgent_records_are_batched(lab):
    """flush_interval = 0 means no writer thread. Writing a batch on the caller for
    every ERROR made an ERROR-heavy producer ~65% slower (1,648 vs 1,002 ns/record
    at a 10% ERROR mix), so urgency applies only when a writer can be woken."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    assert d.urgent_level == "ERROR"
    collector = RecordingSink()
    d.sinks = [collector]

    d.push("ERROR", "payment failed", "payments")
    assert collector.messages == [], "an ERROR was written inline with no writer thread"

    d.flush()
    assert "payment failed" in collector.messages


def test_an_urgent_record_is_delivered_without_waiting_for_the_timer(lab):
    """An ERROR sat in the buffer for up to flush_interval (measured: 501 ms) and
    was lost outright if the process was killed. urgent_level wakes the worker."""
    d = lab.dispatcher(
        capacity=1000,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        urgent_level="ERROR",
    )
    collector = RecordingSink()
    d.sinks = [collector]

    d.push("INFO", "routine", "f")
    d.push("ERROR", "payment failed", "payments")

    assert wait_until(lambda: "payment failed" in collector.messages, timeout=2), (
        "an urgent record waited for the timer"
    )


def test_an_urgent_record_does_not_jump_ahead_of_earlier_records(lab):
    """Urgency means 'wake the worker', never 'write directly'. Bypassing the queue
    is exactly how 'purchase complete' would overtake 'purchase order'."""
    d = lab.dispatcher(
        capacity=1000,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        urgent_level="ERROR",
    )
    collector = RecordingSink()
    d.sinks = [collector]

    d.push("INFO", "purchase order #42", "payments")
    d.push("INFO", "charging card", "payments")
    d.push("ERROR", "payment failed", "payments")

    assert wait_until(lambda: len(collector.messages) == 3, timeout=2)
    assert collector.messages == ["purchase order #42", "charging card", "payment failed"]


def test_an_urgent_record_is_written_by_the_worker_not_the_caller(lab):
    d = lab.dispatcher(
        capacity=1000,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        urgent_level="ERROR",
    )
    collector = RecordingSink()
    d.sinks = [collector]

    d.push("ERROR", "payment failed", "payments")

    assert wait_until(lambda: collector.messages, timeout=2)
    assert set(collector.writer_threads) == {"loglyte-flusher"}


# -- health and configuration --------------------------------------------------


def test_health_reports_queue_depth_and_time_spent_blocked(lab):
    """An operator needs to see back-pressure before it becomes an outage: how
    full the buffer got, and how much time producers lost waiting for space."""
    d = lab.dispatcher(
        capacity=5,
        flush_threshold=1_000_000,
        flush_interval=NEVER,
        overflow_policy="block",
    )
    gate = lab.gate(GatedSink())
    d.sinks = [gate]

    producer = run_in_thread(lambda: [d.push("INFO", f"m{i}", "f") for i in range(30)])
    assert gate.entered.wait(timeout=TIMEOUT)
    assert wait_until(lambda: d.health()["blocked_pushes_total"] > 0), (
        "blocked producers are invisible in health()"
    )

    gate.release()
    producer.join(timeout=TIMEOUT)
    health = d.health()

    assert 0 < health["peak_buffered_records"] <= 5
    assert health["blocked_pushes_total"] > 0
    assert health["blocked_seconds_total"] > 0
    assert health["urgent_level"] == "ERROR"


@pytest.mark.parametrize(
    ("kwargs", "name"),
    [
        ({"overflow_policy": "drop_everything"}, "overflow_policy"),
        ({"block_timeout": -1}, "block_timeout"),
        ({"block_timeout": "soon"}, "block_timeout"),
        ({"urgent_level": "URGENT"}, "urgent_level"),
        ({"urgent_level": 40}, "urgent_level"),
        ({"urgent_level": True}, "urgent_level"),
    ],
)
def test_invalid_back_pressure_settings_are_rejected(kwargs, name):
    """Configuration typos must fail at configuration time, not silently change
    delivery behaviour in production."""
    with pytest.raises(ValueError, match=name):
        DispatcherSink(flush_interval=0, **kwargs)


def test_configure_applies_block_timeout_and_urgent_level(monkeypatch):
    d = DispatcherSink(flush_interval=0)
    monkeypatch.setattr("loglyte.sinks.SINK", d)

    configure(
        sinks=[ListSink(level="INFO")],
        overflow_policy="block",
        block_timeout=0.25,
        urgent_level="CRITICAL",
    )

    assert d.overflow_policy == "block"
    assert d.block_timeout == 0.25
    assert d.urgent_level == "CRITICAL"


def test_configure_leaves_urgent_level_alone_unless_asked(monkeypatch):
    """configure() treats None as 'unchanged', as it does for every other setting,
    so turning urgency off takes an explicit False."""
    d = DispatcherSink(flush_interval=0, urgent_level="WARNING")
    monkeypatch.setattr("loglyte.sinks.SINK", d)

    configure(sinks=[ListSink(level="INFO")])
    assert d.urgent_level == "WARNING"

    configure(sinks=[ListSink(level="INFO")], urgent_level=False)
    assert d.urgent_level is None


def test_toml_configures_back_pressure_and_urgent_level(tmp_path):
    """These are operational settings, so they belong in the TOML file rather than
    in application code."""
    config = tmp_path / "loglyte.toml"
    config.write_text(
        f"""
[loglyte]
flush_interval = 0
flush_threshold = 1
overflow_policy = "block"
block_timeout = 0.5
urgent_level = "WARNING"

[[sinks]]
type = "file"
path = {json.dumps(str(tmp_path / "app.log"))}
format = "json"
"""
    )
    from loglyte.config import load_config

    previous = SINK.sinks
    settings = (
        "overflow_policy",
        "flush_threshold",
        "flush_interval",
        "block_timeout",
        "urgent_level",
    )
    previous_settings = {name: getattr(SINK, name) for name in settings}
    try:
        load_config(config)
        assert SINK.overflow_policy == "block"
        assert SINK.block_timeout == 0.5
        assert SINK.urgent_level == "WARNING"
    finally:
        SINK.sinks = previous
        for name, value in previous_settings.items():
            setattr(SINK, name, value)


def test_toml_can_turn_urgent_flushing_off(tmp_path):
    """TOML has no null, so ``urgent_level = false`` is the way to batch every level."""
    config = tmp_path / "loglyte.toml"
    config.write_text(
        f"""
[loglyte]
flush_interval = 0
urgent_level = false

[[sinks]]
type = "file"
path = {json.dumps(str(tmp_path / "app.log"))}
"""
    )
    from loglyte.config import load_config

    previous_sinks, previous_urgent = SINK.sinks, SINK.urgent_level
    previous_interval = SINK.flush_interval
    try:
        load_config(config)
        assert SINK.urgent_level is None
    finally:
        SINK.sinks = previous_sinks
        SINK.urgent_level = previous_urgent
        SINK.flush_interval = previous_interval


def test_a_slow_sink_throttles_producers_without_any_sink_work_on_their_thread(lab):
    """The end-to-end shape of the fix: producers are still limited by the sink's
    throughput, but they pay for it by waiting, not by running the sink."""
    d = lab.dispatcher(
        capacity=200,
        flush_threshold=50,
        flush_interval=NEVER,
        overflow_policy="block",
    )

    class SlowSink(RecordingSink):
        def _on_write(self, items):
            time.sleep(0.002)

    collector = SlowSink()
    d.sinks = [collector]

    def produce(worker_id):
        for i in range(500):
            d.push("INFO", f"t{worker_id}-{i}", "f")

    producers = [run_in_thread(produce, n) for n in range(4)]
    for producer in producers:
        producer.join(timeout=TIMEOUT)
    assert not any(p.is_alive() for p in producers)

    d.stop(timeout=TIMEOUT)
    assert len(collector.app_messages) == 2000, "block must not lose records under load"
    assert set(collector.writer_threads) == {"loglyte-flusher"}


def test_a_wake_up_landing_mid_drain_is_not_lost(lab):
    """White-box regression test for a lost wake-up.

    Producers skip waking the worker while a wake-up is already pending, so the
    worker must clear its wake event *before* the "pending" flag. In the opposite
    order, a producer landing between the two left the flag set with the event
    cleared, and every later threshold or urgent record waited for the timer. The
    window is too narrow to hit by chance, so the wake event is replaced with one
    that runs an urgent push at exactly that moment.
    """
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=NEVER)
    collector = RecordingSink()
    d.sinks = [collector]
    d.push("INFO", "starts the worker", "f")

    class InterleavingEvent(threading.Event):
        fired = False

        def clear(self):
            if not InterleavingEvent.fired and threading.current_thread().name == "loglyte-flusher":
                InterleavingEvent.fired = True
                # A producer is a different thread; it waits for atomic wake
                # bookkeeping rather than re-entering the writer's buffer lock.
                run_in_thread(d.push, "ERROR", "lands mid-drain", "payments")
            super().clear()

    d.stop(flush=False)
    d._wake = InterleavingEvent()
    d.push("ERROR", "first urgent", "payments")  # restarts the worker on the new event
    assert wait_until(lambda: "lands mid-drain" in collector.messages, timeout=2)

    d.push("ERROR", "next urgent", "payments")
    assert wait_until(lambda: "next urgent" in collector.messages, timeout=2), (
        "a wake-up was lost: the urgent record is waiting for the timer"
    )


def test_logging_restarts_worker_after_a_timed_out_shutdown_eventually_finishes(lab):
    d = lab.dispatcher(flush_threshold=10, flush_interval=0.01)
    gate = lab.gate(GatedSink())
    d.sinks = [gate]
    d.push("ERROR", "stalled write", "test")
    assert gate.entered.wait(timeout=TIMEOUT)
    worker = d._worker
    assert d.stop(timeout=0) is False
    gate.release()
    worker.join(timeout=TIMEOUT)
    assert not worker.is_alive()

    d.push("INFO", "after recovery", "test")
    assert wait_until(lambda: "after recovery" in gate.messages)
    assert d._worker is not worker and d._worker.is_alive()
