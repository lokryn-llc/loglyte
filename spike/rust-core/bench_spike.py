"""Where does loglyte spend its time, and what would a Rust core buy?

Run from the repo root after `maturin develop --release` in spike/rust-core:

    python spike/rust-core/bench_spike.py

It reports, per record:
  1. call path   -- the `log.info(...)` call up to the record landing in the buffer
  2. render      -- turning buffered records into JSON lines (Python vs Rust)
  3. write       -- appending the rendered payload to a file
and checks the Rust renderer's output is byte-identical to loglyte's.
"""

from __future__ import annotations

import os
import random
import statistics
import string
import tempfile
import time

import loglyte_rs

from loglyte import FileSink, configure, get_logger
from loglyte.sinks import SINK

N = 50_000
REPS = 5


def best(fn) -> float:
    times = []
    for _ in range(REPS):
        t = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t)
    return min(times)


def ns(seconds: float) -> float:
    return seconds / N * 1e9


def records(n: int):
    now = time.time()
    return [
        (
            now + i,
            "INFO",
            "checkout",
            "order placed",
            {"order_id": i, "amount": 19.99, "user": "u42"},
        )
        for i in range(n)
    ]


def fuzz_records(n: int):
    rnd = random.Random(7)
    alphabet = string.printable + "éü✓ "

    def val(depth=0):
        kind = rnd.randrange(8 if depth < 2 else 6)
        if kind == 0:
            return None
        if kind == 1:
            return rnd.choice([True, False])
        if kind == 2:
            return rnd.randint(-(2**70), 2**70)
        if kind == 3:
            return rnd.choice([0.1, 1e-7, 1e21, 123456.789, -0.0, 2.5])
        if kind in (4, 5):
            return "".join(rnd.choice(alphabet) for _ in range(rnd.randrange(12)))
        if kind == 6:
            return [val(depth + 1) for _ in range(rnd.randrange(4))]
        return {f"k{j}": val(depth + 1) for j in range(rnd.randrange(4))}

    return [
        (rnd.random() * 2e9, "INFO", "fn", "msg " + str(val()), {f"f{j}": val() for j in range(4)})
        for _ in range(n)
    ]


def main() -> None:
    tmp = tempfile.mkdtemp()
    path = os.path.join(tmp, "out.jsonl")
    sink = FileSink(path, json_mode=True, max_bytes=10**12, retention_count=None)

    # --- correctness ---------------------------------------------------------
    sample = fuzz_records(5_000) + records(100)
    py_out = sink._render(sample)
    rs_out = loglyte_rs.render_json(sample)
    mismatches = [
        (a, b) for a, b in zip(py_out.splitlines(), rs_out.splitlines(), strict=True) if a != b
    ]
    print(f"correctness: {len(sample) - len(mismatches)}/{len(sample)} lines identical")
    for a, b in mismatches[:3]:
        print("  py:", a[:160])
        print("  rs:", b[:160])

    # --- 1. call path --------------------------------------------------------
    # No sink output: huge threshold, no background flusher, buffer cleared per rep.
    configure([sink], flush_threshold=10**6, flush_interval=0)
    log = get_logger("checkout")

    def calls():
        for i in range(N):
            log.info("order placed", order_id=i, amount=19.99, user="u42")
        SINK._buffer.clear()

    call_ns = ns(best(calls))

    # --- 2. render -----------------------------------------------------------
    batch = records(N)
    py_render = ns(best(lambda: sink._render(batch)))
    rs_render = ns(best(lambda: loglyte_rs.render_json(batch)))

    # --- 3. write ------------------------------------------------------------
    payload = sink._render(batch)

    def write():
        with open(path, "a", encoding="utf-8") as f:
            f.write(payload)

    write_ns = ns(best(write))

    # --- end to end ------------------------------------------------------------
    configure([sink], flush_threshold=1000, flush_interval=0)

    def e2e():
        for i in range(N):
            log.info("order placed", order_id=i, amount=19.99, user="u42")
        SINK.flush()

    e2e_py = ns(best(e2e))
    original = type(sink)._render
    type(sink)._render = lambda self, items, colour=False: loglyte_rs.render_json(items)
    try:
        e2e_rs = ns(best(e2e))
    finally:
        type(sink)._render = original

    total = call_ns + py_render + write_ns
    print(f"\nper record, best of {REPS} x {N:,} (CPython {os.sys.version.split()[0]})")
    print(f"  call path      {call_ns:7.0f} ns  ({call_ns / total:4.0%})")
    print(f"  render (py)    {py_render:7.0f} ns  ({py_render / total:4.0%})")
    print(f"  render (rust)  {rs_render:7.0f} ns  -> {py_render / rs_render:.1f}x faster")
    print(f"  write          {write_ns:7.0f} ns  ({write_ns / total:4.0%})")
    print(
        f"\nend to end: python {e2e_py:.0f} ns, rust renderer {e2e_rs:.0f} ns "
        f"-> {e2e_py / e2e_rs:.2f}x"
    )
    print(f"ceiling if render cost were zero: {total / (call_ns + write_ns):.2f}x")
    _ = statistics


if __name__ == "__main__":
    main()
