# Changelog

All notable changes to Loglyte are documented here.

## 2.0.0 - Unreleased

A major release: how records are delivered changed, and so did the shape of a record.
Applications that only call `logger` and configure built-in sinks need no code
changes, but should read the first three items below. Code that implements its own
sink or sink filter must check the record shape.

### Breaking changes

- **Records have six fields.** A record is now
  `(timestamp, level, logger, message, extra, seq)`; it was five fields in 1.x. A custom
  `BaseSink.write_batch` or sink filter that unpacks a record into exactly five names
  (`for ts, level, name, msg, extra in items:`) raises on every batch, and that sink's
  records are lost (each failure is reported on stderr). Index instead (`record[3]`),
  or unpack with a catch-all (`ts, level, name, msg, extra, *rest = record`), which
  works with both 1.x and 2.x records. Custom *renderers* are unaffected: they are still
  called with five arguments.
- **`overflow_policy` defaults to `"block"`.** A full buffer makes the logging call wait
  for room instead of evicting the oldest record. Set `overflow_policy = "drop_oldest"`
  to keep the 1.x behaviour (in 1.x the buffer rarely filled, because the inline flush
  slowed producers down to sink speed; see below).
- **ERROR and CRITICAL records are flushed promptly by default** (`urgent_level =
  "ERROR"`). Set `urgent_level = false` to batch every level as 1.x did.
- **Batches are written by a background thread, not by the logging call.** Sinks are now
  called from the `loglyte-flusher` thread whenever it is running
  (`flush_interval > 0`). Custom sinks must not rely on running on the thread that
  logged. `flush_interval = 0` keeps the 1.x synchronous behaviour.
- **JSON and logfmt output gain a `seq` field**, and a user field named `seq` is emitted
  as `extra_seq`. Log pipelines with a strict schema may need to allow it.

### Upgrading from 1.x

1. Search custom sinks and filters for five-name record unpacking and change it as above.
2. Decide whether a full buffer should block (the new default) or drop; set
   `overflow_policy` and, if blocking, consider a `block_timeout`.
3. If a log pipeline has a fixed schema, allow the new `seq` field.

### Changed -- delivery and back-pressure

- **Logging calls no longer write batches.** A single background writer renders and
  writes every batch, including rotation, gzip compression and retry backoff.
  Previously the call that reached `flush_threshold` did all of that on the caller's
  thread, and with several threads every producer queued behind the flush lock (one
  call measured 470 ms against a 20 ms sink). Reaching the threshold now wakes the
  writer. `flush_interval = 0` keeps the previous synchronous behaviour.
- **`overflow_policy` defaults to `"block"`**, a new policy: when the buffer is full, the
  logging call waits for room and nothing is lost. The new `block_timeout` setting
  bounds the wait; a record that times out is dropped and reported. `drop_oldest` (the
  previous default) and `drop_newest` are unchanged, and now actually apply. Before,
  producers were slowed to sink speed by the inline flush, so the buffer rarely filled.
- **New `urgent_level`, default `"ERROR"`**: a record at or above it wakes the writer
  immediately instead of waiting up to `flush_interval` (measured: up to 501 ms). It
  never bypasses the queue, so it cannot overtake earlier records. With
  `flush_interval = 0` there is no writer to wake, so urgent records are batched like
  the rest. Set `urgent_level = false` (TOML) or `configure(urgent_level=False)` to
  batch every level.
- **`flush()` hands the work to the writer and waits** until everything logged before
  the call is written. It no longer writes alongside the worker. `shutdown()` has the
  writer write the final batch, so its `timeout` bounds that write too.
- **Records carry a sequence number**, `seq`, assigned as each record is accepted (see
  Breaking changes for the record shape). JSON and logfmt output include it; text
  output is unchanged. Timestamps are never adjusted; sort by `seq` to recover the exact
  order, and read a gap in `seq` as dropped records.
- Overflow notices are placed where the records went missing (at the end of the batch
  for `drop_newest` and timed-out blocks, not always at the start) and include
  `dropped_seq_first` / `dropped_seq_last`.
- `health()` adds `peak_buffered_records`, `blocked_pushes_total`,
  `blocked_seconds_total`, `last_seq`, `written_seq`, `block_timeout` and
  `urgent_level`, and no longer waits for an in-progress write, so a stalled sink cannot
  stall a health check.
- A backlog is written to sinks in slices of at most `max(flush_threshold, 1000)`
  records.

### Changed -- performance

- **`FileSink` keeps its log file open between batches** instead of opening and closing
  it for every batch. One `stat` per batch still detects a file that was renamed
  (logrotate, another process's rotation) or deleted, and the sink then starts a new
  file. It also reopens in a forked child and after a failed write. Every batch is
  flushed to the OS before `write_batch` returns, as before. With `process_safe = true`
  the file is still opened per batch, because Windows cannot rotate a file that another
  process holds open.
- **JSON and logfmt rendering reuse one JSON encoder.** `json.dumps(..., default=str)`
  built a new encoder on every call: once per record for JSON, once per field for
  logfmt. Output is byte-for-byte identical.
- Together, for a program that does nothing but log to a file (container measurements,
  medians of 7-15 runs, relative to 1.x): JSON 1.30x -> 1.05x, logfmt 1.15x -> 0.71x,
  text 1.39x -> 1.20x with the background writer; with `flush_interval = 0`, JSON
  0.87-0.91x and text 0.85-0.97x of the cost before these two changes.

### Added

- `BaseSink.close()`: an optional hook to release resources held between batches. The
  dispatcher calls it on sinks it replaces and when it stops; a closed sink stays usable.
  `FileSink` implements it.

### Local backlog completion

- Fix positional logger injection, scoped caller metadata, supplied tracebacks and
  Python 3.10 exception preservation. Reject generator decorators explicitly.
- Join the writer before fork; add bounded flushes, dispatcher-owned reconfiguration,
  unlimited-wait reset and optional idle file release. Reclaim unused path locks.
- Precompute argument bindings, merge context once and synchronize sink rendering and
  wake bookkeeping for the tested free-threaded interpreter.
- Extend benchmark coverage, content checks, isolated results, joint controls, paired
  revisions, distribution diagnostics and enforced/manual CI checks. Document mutable
  fields, retry duplication and the native spike decision. See local validation.

### Fixed

- Restart periodic flushing after a timed-out shutdown's worker eventually exits.
- Report a sink failure if a gzip writer exhausts its attempts to register on a live
  log, rather than writing through an unregistered handle that rotation may have removed.
- Reject malformed benchmark baselines (including empty cases and non-finite timings)
  before running comparisons, and benchmark the current dispatcher defaults.

- **Unlocked gzip rotation no longer loses records when several processes write one
  log** (TODO.md B6). A rotating writer compressed and deleted the rotated file at once,
  so a record another writer appended to it a moment later went to a file nobody could
  reach (in a 4-process stress test, 22-33 of 40 runs lost records). Writers now
  register on the log with a shared file lock while they point at it, and a rotated
  file is compressed only once no writer is attached: by the rotating writer if it
  can (always, when it is the only writer), otherwise by the last writer to let go or a
  later rotation. Retention never deletes a file a writer is attached to, counts an
  archive and its `.gz` as one, and leftover uncompressed archives (a killed writer, an
  interrupted compression) are compressed by the next rotation. Stress tests: 0 records
  lost in 60 runs of 4 and 6 processes. Only loglyte writers are tracked; POSIX only.
  Batches pay nothing: the lock is taken once, when a writer opens the file. On a
  filesystem that refuses file locks the sink falls back to compressing at rotation,
  as before.
- Rotating a file that is still empty (a writer's stale rotation decision can catch a
  file another writer has only just created) no longer leaves an empty archive behind
  under gzip.
- **A sink that logs can no longer reorder records.** A record logged while a sink was
  writing (for example by an HTTP client inside a network sink, with the stdlib bridge
  installed) restarted the flush on the same thread. That wrote newer records, such as
  "purchase complete", to every sink before the batch in flight, such as "purchase
  order". A sink that logged on every write recursed until `RecursionError`. Such
  records now go out with the next batch.
- Timestamps are taken under the lock that orders the buffer, so across threads they no
  longer run backwards relative to file order except when the wall clock itself steps
  back (measured: 4,625 of 160,000 adjacent records before, 0 after).

- **File rotation no longer loses records under gzip compression.** Rotated files are
  now named `<log>.<timestamp>.<token>`, and both the plain and the `.gz` name are
  claimed with an exclusive create before the file is moved. Previously only the
  uncompressed name was checked, so every rotation within the same second overwrote the
  previous `.gz` archive.
- **Retention only deletes files loglyte itself rotated.** Candidates must match the
  rotation name exactly; `app.log.audit`, `app.log.backup`, another sink's file and the
  `app.log.lock` sidecar are neither deleted nor counted against `retention_count`.
  Archives written by earlier versions (`<log>.<timestamp>[.<counter>]`) are still pruned.
- **On POSIX, processes rotating one file without `process_safe` no longer collide on names or fail when another process rotates first.**
  Claiming the name with `O_EXCL` means two processes cannot pick the same target, and a
  process that loses a rotation race -- at the size check or at the rename -- skips that
  rotation instead of raising `FileNotFoundError`. With `compression = "gzip"`, unlocked
  writers can still lose a record appended after another process compressed the file;
  use `process_safe = true` whenever several processes write one file.

### Changed

- Rotated file names gained a short random token (`app.log.2026-08-10_14-03-01.9f2c7ab4`).
  Tooling that matches rotated logs by exact name needs updating; a `<log>.*` glob is
  unaffected.

- Relicense Loglyte from GPL-3.0-only to MIT. Earlier releases retain their
  original license.
- Fix `logger.bind()` scopes that were re-entered or shared between threads or
  tasks. They raised `RuntimeError`/`ValueError`, could hide the application's own
  exception, and could leave bound fields attached to later records (for example on
  pooled worker threads). A scope exited out of order now repairs the log context
  before reporting the error.
- Fix `RuntimeError` when a `logger.bind()` scope is entered in one decorated
  function and exited in another (for example before/after request hooks).
- Make `@logger`, `@logger.critical` and `catch()` much cheaper per call: a decorator
  without `bind` no longer enters a context scope, and `bind` uses a class-based scope
  instead of a generator.
- Discard below-threshold calls (for example `logger.debug` with an `INFO` sink)
  about twice as fast, on par with the standard library. Discarded calls through
  `logger.bind()` and bound loggers no longer merge fields first.
  `DispatcherSink.min_level` is now public (read-only); it was `_min_level`.
- Stop the `DeprecationWarning` on Python 3.14 when decorating a function with
  `@logger`: use `inspect.iscoroutinefunction` instead of the deprecated
  `asyncio.iscoroutinefunction`.
- Withdraw the README's performance figures, which came from a pre-1.0 benchmark
  snapshot. The benchmark suite can now calibrate a per-machine baseline and tell
  machine noise from a real change (`python -m benchmarks --calibrate` / `--check`);
  see `benchmarks/RESULTS.md`.
- Correct documentation that contradicted behaviour: the default sink is stdout at
  `INFO`, and the logging call that reaches `flush_threshold` flushes the batch
  (rendering, writing, rotation and gzip compression) on its own thread. See the new
  README "Flushing" section.

## 1.0.0 - 2026-08-10

First public release.

- Global `logger` API for structured events.
- Optional `@logger` and `@logger.critical` function/class decorators.
- TOML-first configuration, buffered dispatch, JSON/text/logfmt sinks, redaction,
  rotation, and explicit process-safe file writing.
- Standard-library logging bridge and structured exception capture.
