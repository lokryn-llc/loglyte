"""Delivery order: a record must never overtake a record logged before it.

The motivating case is a payment: "purchase complete" must never appear before
"purchase order", in any sink, under any amount of load.

Order within a thread and across a thread handoff already holds, and the guard
tests here keep it that way while the flushing path is rewritten. What does not
hold today is a sink that logs: ``_flush_lock`` is an ``RLock``, so a record logged
from inside a sink restarts ``flush()`` on the writer thread and delivers newer
records before the batch already in flight.

Order is decided by one thing only: the sequence number assigned when a record is
accepted into the buffer. Timestamps are left exactly as they were measured --
wall clocks step backwards, and a logging library should report that rather than
hide it -- so ``seq`` is what forensics should sort by.
"""

import itertools
import json
import threading
import time

import loglyte.sinks

from .conftest import ListSink
from .support import TIMEOUT, RecordingSink, run_in_thread, wait_until

NEVER = 30.0


def _entries(collector):
    return [json.loads(line) for line in collector.lines]


# -- a sink that logs ----------------------------------------------------------


def test_a_sink_that_logs_cannot_reorder_the_stream(lab):
    """An HTTP sink whose client logs (urllib3 does, and the stdlib bridge feeds it
    back in) re-enters flush() on the writer thread. The nested flush delivers
    newer records first, so 'purchase complete' arrives before 'purchase order'.

    Reproduced: both sinks received
    ['purchase complete #42', 'http retry', 'purchase order #42'].
    """
    d = lab.dispatcher(capacity=1000, flush_threshold=2, flush_interval=0)

    class ChattySink(RecordingSink):
        logged = False

        def _on_write(self, items):
            if self.logged:
                return
            self.logged = True
            # The request thread carries on while this sink is writing.
            handoff = run_in_thread(d.push, "INFO", "purchase complete #42", "payments")
            handoff.join(timeout=TIMEOUT)
            # ... and the sink's own HTTP client logs while sending.
            d.push("INFO", "http retry", "urllib3")

    http, archive = ChattySink(), RecordingSink()
    d.sinks = [http, archive]

    d.push("INFO", "purchase order #42", "payments")
    d.flush()
    d.flush()

    for sink in (http, archive):
        messages = sink.messages
        assert messages.index("purchase order #42") < messages.index("purchase complete #42"), (
            f"a sink that logs reordered the stream: {messages}"
        )


def test_a_sink_that_logs_on_every_write_does_not_recurse(lab, capsys):
    """The same re-entry with a sink that logs on every write recursed until a
    RecursionError: 99 records were delivered and the application's own record
    came out last."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1, flush_interval=0)

    class ChattySink(RecordingSink):
        def _on_write(self, items):
            d.push("INFO", "sending batch", "urllib3")

    collector = ChattySink()
    d.sinks = [collector]

    # In a thread: a writer that chased its own sink's records would never return.
    caller = run_in_thread(d.push, "INFO", "purchase order", "payments")
    caller.join(timeout=TIMEOUT)
    assert not caller.is_alive(), "the writer is chasing records its own sink logs"

    assert collector.messages == ["purchase order"], (
        "a record logged by a sink must go out in the next batch, not inside this one"
    )
    assert "internal error" not in capsys.readouterr().err


def test_flush_called_from_inside_a_sink_does_not_deadlock(lab):
    """Removing re-entrancy must not turn a sink's own flush() into a self-join."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)

    class FlushingSink(RecordingSink):
        def _on_write(self, items):
            d.flush()

    collector = FlushingSink()
    d.sinks = [collector]

    caller = run_in_thread(lambda: (d.push("INFO", "m0", "f"), d.flush()))
    caller.join(timeout=TIMEOUT)
    assert not caller.is_alive(), "flush() from inside a sink deadlocked"
    assert collector.messages == ["m0"]


# -- ordering guards -----------------------------------------------------------


def test_one_producer_keeps_its_order_across_many_batches(lab):
    """Guard: with the worker flushing, a single producer's records must come out
    in the order they were logged, however the batches fall."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=16, flush_interval=0.005)
    collector = RecordingSink()
    d.sinks = [collector]

    for i in range(5000):
        d.push("INFO", f"m{i}", "payments")
    d.stop(timeout=TIMEOUT)

    assert collector.app_messages == [f"m{i}" for i in range(5000)]


def test_order_survives_a_handoff_between_threads(lab):
    """Guard: the payments case across threads. One thread logs the order and hands
    the work on; another logs the completion. Completion must never come first."""
    import queue

    d = lab.dispatcher(capacity=100_000, flush_threshold=64, flush_interval=0.005)
    collector = RecordingSink()
    d.sinks = [collector]
    handoff = queue.Queue()

    def place():
        for i in range(2000):
            d.push("INFO", f"order-{i}", "payments")
            handoff.put(i)
        handoff.put(None)

    def complete():
        while (i := handoff.get()) is not None:
            d.push("INFO", f"complete-{i}", "payments")

    threads = [run_in_thread(place), run_in_thread(complete)]
    for thread in threads:
        thread.join(timeout=TIMEOUT)
    d.stop(timeout=TIMEOUT)

    position = {message: index for index, message in enumerate(collector.app_messages)}
    violations = [i for i in range(2000) if position[f"complete-{i}"] < position[f"order-{i}"]]
    assert violations == [], f"completion overtook its order for {violations[:5]}"


def test_every_sink_receives_the_same_order(lab):
    """A console sink and a file sink must tell the same story; support cannot
    reconcile two different orderings of one incident."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=32, flush_interval=0.005)
    console, archive = RecordingSink(), RecordingSink()
    d.sinks = [console, archive]

    def produce(worker_id):
        for i in range(500):
            d.push("INFO", f"t{worker_id}-{i}", "payments")

    threads = [run_in_thread(produce, n) for n in range(4)]
    for thread in threads:
        thread.join(timeout=TIMEOUT)
    d.stop(timeout=TIMEOUT)

    assert console.app_messages == archive.app_messages
    assert len(console.app_messages) == 2000


def test_explicit_flushes_and_the_worker_never_interleave(lab):
    """Applications call flush() at checkpoints while the worker runs. Two writers
    are how half a batch ends up inside another batch."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=32, flush_interval=0.005)
    collector = RecordingSink()
    d.sinks = [collector]
    stop = threading.Event()

    def produce(worker_id):
        for i in range(500):
            d.push("INFO", f"t{worker_id}-{i}", "payments")

    def flusher():
        while not stop.is_set():
            d.flush()

    producers = [run_in_thread(produce, n) for n in range(4)]
    flushers = [run_in_thread(flusher, name="flusher") for _ in range(3)]
    for producer in producers:
        producer.join(timeout=TIMEOUT)
    stop.set()
    for thread in flushers:
        thread.join(timeout=TIMEOUT)
    d.stop(timeout=TIMEOUT)

    messages = collector.app_messages
    assert len(messages) == 2000, "records were lost or duplicated by concurrent flushes"
    seen = {}
    for message in messages:
        worker_id, index = (int(part) for part in message[1:].split("-"))
        assert seen.get(worker_id, -1) < index, f"{message} came out late"
        seen[worker_id] = index


def test_flush_is_a_barrier_for_everything_logged_before_it(lab):
    """Guard: when flush() returns, every record logged before the call has reached
    the sinks. Shutdown handlers and tests rely on this."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=1_000_000, flush_interval=NEVER)
    collector = RecordingSink()
    d.sinks = [collector]

    for i in range(100):
        d.push("INFO", f"m{i}", "f")
    d.flush()

    assert collector.app_messages == [f"m{i}" for i in range(100)]


def test_shutdown_delivers_everything_in_order(lab):
    d = lab.dispatcher(capacity=100_000, flush_threshold=64, flush_interval=0.01)
    collector = RecordingSink()
    d.sinks = [collector]

    for i in range(1000):
        d.push("INFO", f"m{i}", "payments")
    assert d.stop(timeout=TIMEOUT) is True

    assert collector.app_messages == [f"m{i}" for i in range(1000)]


def test_swapping_sinks_under_load_splits_the_stream_without_overlap(lab):
    """Reconfiguration mid-traffic must cut the stream at one point: the old sink
    gets a prefix, the new sink the rest, with nothing duplicated or reordered."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=16, flush_interval=0.005)
    old, new = RecordingSink(), RecordingSink()
    d.sinks = [old]

    def produce():
        for i in range(3000):
            d.push("INFO", f"m{i}", "payments")

    producer = run_in_thread(produce)
    assert wait_until(lambda: len(old.app_messages) > 50)
    d.sinks = [new]
    producer.join(timeout=TIMEOUT)
    d.stop(timeout=TIMEOUT)

    before, after = old.app_messages, new.app_messages
    assert set(before).isdisjoint(after), "a record was delivered to both sink sets"
    assert before + after == [f"m{i}" for i in range(3000)], (
        "the stream was not split cleanly at the swap"
    )


# -- sequence numbers ----------------------------------------------------------


def test_records_carry_a_unique_increasing_sequence_number(lab):
    """Forensics need a total order that survives batching, threads and a clock
    that steps backwards."""
    d = lab.dispatcher(capacity=100_000, flush_threshold=8, flush_interval=0.005)
    collector = ListSink(level="DEBUG", json_mode=True)
    d.sinks = [collector]

    for i in range(200):
        d.push("INFO", f"m{i}", "payments")
    d.stop(timeout=TIMEOUT)

    sequences = [entry["seq"] for entry in _entries(collector)]
    assert len(sequences) == 200
    assert all(isinstance(value, int) for value in sequences)
    assert sequences == sorted(sequences), "sequence numbers are not in delivery order"
    assert len(set(sequences)) == 200, "sequence numbers are not unique"
    assert sequences[-1] - sequences[0] == 199, "sequence numbers are not contiguous"


def test_sequence_numbers_order_records_a_backwards_clock_cannot(lab, monkeypatch):
    """Decision: timestamps are reported exactly as measured, never clamped. An
    NTP step backwards must show up in the timestamps and must not affect order."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    collector = ListSink(level="DEBUG", json_mode=True)
    d.sinks = [collector]

    base = time.time()
    stamps = [base + 2.0, base + 1.0, base]
    counter = itertools.count()

    def stepping_clock():
        index = next(counter)
        return stamps[index] if index < len(stamps) else base

    monkeypatch.setattr(loglyte.sinks.time, "time", stepping_clock)
    for i in range(3):
        d.push("INFO", f"m{i}", "payments")
    monkeypatch.undo()
    d.flush()

    entries = _entries(collector)
    assert [entry["message"] for entry in entries] == ["m0", "m1", "m2"]
    assert [entry["timestamp"] for entry in entries] == stamps, (
        "timestamps must be reported as measured, not rewritten to look ordered"
    )
    assert [entry["seq"] for entry in entries] == sorted(entry["seq"] for entry in entries)


def test_a_user_field_named_seq_cannot_overwrite_the_sequence_number(lab):
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    collector = ListSink(level="DEBUG", json_mode=True)
    d.sinks = [collector]

    d.push("INFO", "m0", "payments", {"seq": "user-supplied"})
    d.flush()

    entry = _entries(collector)[0]
    assert isinstance(entry["seq"], int)
    assert entry["extra_seq"] == "user-supplied"


def test_logfmt_carries_the_sequence_number(lab):
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    collector = ListSink(level="DEBUG", render_mode="logfmt")
    d.sinks = [collector]

    d.push("INFO", "m0", "payments")
    d.flush()

    assert "seq=" in collector.lines[0]


def test_text_output_stays_human_readable(lab):
    """Guard: seq is for machines. The console format does not change."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    collector = ListSink(level="DEBUG")
    d.sinks = [collector]

    d.push("INFO", "hello", "payments")
    d.flush()

    assert collector.lines == ["[INFO] payments: hello"]


def test_a_sink_filter_can_read_the_sequence_number(lab):
    """Custom sinks and filters are the place forensics gets wired in, so the
    sequence number has to be on the record, not only in the rendered line."""
    d = lab.dispatcher(capacity=1000, flush_threshold=1_000_000, flush_interval=0)
    collector = ListSink(level="DEBUG")
    seen = []

    def remember(record):
        seen.append(record[5])
        return True

    collector.add_filter(remember)
    d.sinks = [collector]

    for i in range(3):
        d.push("INFO", f"m{i}", "payments")
    d.flush()

    assert len(seen) == 3
    assert all(isinstance(value, int) for value in seen)
    assert seen == sorted(seen)


def test_a_record_built_without_a_sequence_number_still_renders():
    """Guard: hand-built records (tests, custom bridges) predate seq and must keep
    working."""
    collector = ListSink(level="INFO", json_mode=True)
    collector.write_batch([(1700000000.0, "INFO", "f", "hand built", {})])

    entry = json.loads(collector.lines[0])
    assert entry["message"] == "hand built"
    assert "seq" not in entry


# -- working through a backlog -------------------------------------------------


def _stall_then_backlog(lab, backlog, **kwargs):
    """Park the worker inside a sink, then queue ``backlog`` more records."""
    from .support import GatedSink

    d = lab.dispatcher(flush_interval=NEVER, **kwargs)
    gate = lab.gate(GatedSink())
    d.sinks = [gate]
    d.push("ERROR", "m0", "payments")  # urgent: the worker picks it up and stalls
    assert gate.entered.wait(timeout=TIMEOUT)
    for i in range(1, backlog + 1):
        d.push("INFO", f"m{i}", "payments")
    return d, gate


def test_a_backlog_is_written_in_bounded_batches_and_in_order(lab):
    """When the writer falls behind, one giant batch would hold the GIL for the
    whole render and make every sink call as large as the backlog. It is written
    in bounded batches instead, oldest first."""
    d, gate = _stall_then_backlog(lab, 3500, capacity=10_000, flush_threshold=10)

    gate.release()
    d.stop(timeout=TIMEOUT)

    assert gate.app_messages == [f"m{i}" for i in range(3501)]
    sizes = [len(batch) for batch in gate.batches]
    assert max(sizes) <= 1000, f"a backlog was written as one oversized batch: {sizes}"


def test_flush_waits_for_a_backlog_larger_than_one_batch(lab):
    d, gate = _stall_then_backlog(lab, 2500, capacity=10_000, flush_threshold=10)

    gate.release()
    d.flush()

    assert gate.app_messages == [f"m{i}" for i in range(2501)], (
        "flush() returned before every earlier record was written"
    )


def test_the_overflow_marker_is_at_the_gap_for_a_large_backlog(lab):
    """A pending drop makes the writer take the whole backlog at once, so the
    notice can go exactly where the records went missing."""
    d = lab.dispatcher(
        capacity=2500,
        flush_threshold=10,
        flush_interval=0,
        overflow_policy="drop_newest",
    )
    collector = RecordingSink()
    d.sinks = [collector]
    d.flush_threshold = 10**9  # stand in for a writer that cannot keep up

    for i in range(3000):
        d.push("INFO", f"m{i}", "payments")
    d.flush()

    messages = collector.messages
    assert messages[:2500] == [f"m{i}" for i in range(2500)]
    assert "buffer overflow" in messages[2500]
    assert len(messages) == 2501


def test_shutdown_finishes_under_sustained_load(lab):
    """Each write pass covers the records that existed when it began, then
    returns. A worker that chased a backlog which never empties would never get
    back to check for stop, and shutdown would time out under load.

    The load is constructed rather than raced for: every write queues a fresh
    backlog from another thread before it returns, so there is always more to
    write when a pass ends, however fast or slow this machine schedules threads.
    """
    d = lab.dispatcher(capacity=100_000, flush_threshold=100, flush_interval=NEVER)
    writes = []

    class RefillingSink(RecordingSink):
        def _on_write(self, items):
            writes.append(len(items))
            batch = len(writes)
            refill = run_in_thread(
                lambda: [d.push("INFO", f"b{batch}-{i}", "payments") for i in range(200)]
            )
            refill.join(timeout=TIMEOUT)

    d.sinks = [RefillingSink()]
    d.push("ERROR", "start", "payments")  # urgent: the first write starts the cycle

    assert wait_until(lambda: len(writes) >= 20), "the load never built up"
    assert d.stop(flush=False, timeout=TIMEOUT) is True, (
        "the worker never came back from chasing the backlog to see the stop"
    )
