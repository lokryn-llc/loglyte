# Spike: should Loglyte be rewritten in Rust?

**Short answer: no full rewrite.** The part of Loglyte that Rust can speed up
is rendering records to text. The per-call cost in Python stays the same
whatever the backend is written in. An optional native renderer gets most of
the gain while Loglyte stays a zero-dependency, pure-Python package.

## What was built

`src/lib.rs` is a ~200-line PyO3 extension (abi3, Python 3.10+). It exposes
`render_json(batch)`, which takes the exact batch Loglyte buffers
(`(ts, level, logger, message, extra)` tuples) and returns the JSON-lines
payload. Its output is **byte-identical** to `BaseSink._format_item`, including
CPython's `repr(float)` spelling, `ensure_ascii` escapes, big ints, nested
lists and dicts, the `extra_` prefix for reserved keys, and `str()` fallback.
`bench_spike.py` checks this on 5,100 fuzzed records and 40,000 random floats
(0 mismatches) and then times each stage.

```bash
cd spike/rust-core && maturin develop --release && cd ../..
python spike/rust-core/bench_spike.py
```

## Results

Windows 11, CPython 3.12, 50,000 records with 3 fields each, best of 5.
These are absolute numbers for this machine. The ratios carry over better.

| stage | ns/record | share |
| --- | ---: | ---: |
| call path (`log.info(...)` to buffer) | 1,100 | 23% |
| render, JSON, Python | 3,565 | 74% |
| render, JSON, **Rust spike** | 551 | **6.5x faster** |
| write to file | 134 | 3% |

End to end in JSON mode, the Rust renderer is **2.8x faster** (4,876 to 1,754
ns/record). The ceiling, if rendering cost nothing at all, is 3.9x.

Text mode (the default) renders in about 1,040 ns/record in Python. A native
renderer there would give roughly **1.5x** end to end. That is an estimate;
text rendering was not ported.

For comparison, swapping `json.dumps` for `orjson` inside the existing Python
loop gave 2x on the render stage, not 6.5x. The per-record Python loop is a
large part of the cost. Rendering the whole batch in native code is what
removes it.

## Why not rewrite the whole thing

1. **The call path is a floor.** Building the kwargs dict, the method call,
   the level check, the lock and the deque append all happen in the
   interpreter. That is about 1,100 ns here: 23% in JSON mode and around half
   in text mode. Moving `push` into Rust saves the lock and the tuple, but not
   the Python call or the dict.
2. **The GIL.** Rendering reads Python objects, so it holds the GIL even in a
   Rust thread. True off-thread rendering would mean converting every value
   into Rust at push time, which moves cost onto the caller's thread, the one
   place it hurts. (This changes only on free-threaded 3.13t/3.14t builds.)
3. **Packaging.** You would ship wheels for Windows, macOS and Linux on x86
   and ARM, plus musl, plus free-threaded builds (abi3 does not cover them),
   and keep a source build working. That becomes permanent CI and release
   work for a one-person project.
4. **The pitch.** "Pure Python, no dependencies, 4–7x faster than stdlib" is
   a clean story. A mandatory native core gives it up, and makes it harder for
   others to contribute.
5. **Prior art.** Microsoft's `picologging` (a C-accelerated stdlib-compatible
   logger) showed the speed is there, and also showed the maintenance cost of
   a native logging core.

## Recommendation

Ship an **optional accelerator**, for example `pip install loglyte[fast]`,
which pulls in a `loglyte-accel` abi3 wheel built with maturin:

- Loglyte imports it if present and uses it only on the plain path (built-in
  JSON, text or logfmt renderer, no custom renderer, filters or redactor).
  Anything else falls back to Python.
- Byte-for-byte equality with the Python renderer is enforced by the fuzz
  test from this spike, in CI, for every supported Python version.
- Expected gain: about 2.8x end to end for JSON, about 1.5x for text.
- Effort: about 1–2 weeks. That covers porting text and logfmt, wiring the
  fallback, and a maturin-action wheel matrix.

Do it only if JSON throughput is a real selling point (it is the mode used
for log shipping). Otherwise, the next performance win is the
filtered-record path, where Loglyte is slower than stdlib (114 vs 64 ns), and
that can be done in pure Python.
