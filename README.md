# loglyte

Fast, structured Python logging with one import, optional function awareness,
and TOML configuration.

```python
from loglyte import logger

logger.info("Server started", port=8080)
logger.error("Payment failed", order_id=order_id)
```

No logger factories, module names, or runtime sink setup are required for ordinary
application logging. Loglyte buffers records in memory and renders/writes them in
batches, so most logging calls only append a record to the buffer (see
[Flushing](#flushing) for where the batch work runs).

Python 3.10+. The only conditional dependency is `tomli` on Python 3.10, where TOML
is not yet in the standard library.

## The model

Use the global `logger` for normal events. Add `@logger` only where function or class
awareness adds value:

```python
from loglyte import logger


@logger(bind=("request_id", "user_id"))
def charge(order_id, request_id, user_id, log=None):
    log.info("Charging order", order_id=order_id)
    reserve_inventory(order_id, log=log)


def reserve_inventory(order_id, *, log):
    # This retains the parent operation's identity and bound context.
    log.info("Inventory reserved", order_id=order_id)
```

The decorator captures the function identity once at import time. It binds selected
arguments for the call and injects `log` only if the function declares `log=None`.
Global `logger` calls inside the decorated scope inherit the bound fields too.

Decorate a class when that policy belongs on all of its public methods:

```python
@logger(bind=("tenant_id",))
class BillingService:
    def charge(self, tenant_id, order_id, log=None):
        log.info("Charging", order_id=order_id)
```

Private methods and `__init__` are not wrapped. Instance methods, static methods, and
class methods are.

Use `@logger.critical` for an error boundary. It logs the traceback and re-raises the
exception—it never changes application control flow by swallowing an error.

```python
@logger.critical(bind=("job_id",))
def run_job(job_id):
    raise RuntimeError("worker unavailable")
```

For context that is not a function parameter, use a short scope:

```python
with logger.bind(request_id=request_id):
    logger.info("Request accepted")
```

Context is backed by `contextvars`, so concurrent asyncio tasks and threads have
independent scopes. A new thread's initial context follows Python's
`thread_inherit_context` policy (enabled by default on free-threaded builds); pass
an empty `contextvars.Context` when a new thread must start without request fields.

Generator and async-generator functions are rejected by the decorators. Bind an
explicit scope around iteration, or decorate the consumer instead.

## Configuration

Put `loglyte.toml` at the application working directory, or set `LOGLYTE_CONFIG` to
its path. Loglyte discovers it once when imported. Configuration mistakes fail early
with a clear error rather than silently changing production logging.

```toml
[loglyte]
flush_threshold = 500
flush_interval = 0.25
overflow_policy = "block"   # block (default), drop_newest, or drop_oldest
block_timeout = 2.0         # optional: longest a log call waits for room
urgent_level = "ERROR"      # default; false to batch every level
failure_policy = "retry"
retry_attempts = 2

[[sinks]]
type = "stderr"
level = "INFO"
format = "text"
color = "auto" # auto, always, or never
sample = 1.0
rate_limit = 500 # records per second for this sink
redact = ["password", "token", "authorization"]

[[sinks]]
type = "file"
path = "logs/app.jsonl"
level = "DEBUG"
format = "json"
max_bytes = 10_000_000
rotation_seconds = 86_400
retention_count = 7
process_safe = true
compression = "gzip"
idle_timeout = 30.0 # optional: release an idle file and its rotation claim
```

Supported sink types are `stderr`, `stdout`, and `file`; formats are `text`, `json`,
and `logfmt`. Configure all deployment behavior here: levels, redaction, rotation,
queue flushes, retry behavior, sampling, and overflow policy. `color = "auto"` only
emits ANSI colour to a TTY; use `"always"` for a local terminal or `"never"` for plain
text. Sampling and rate limits are applied per sink when a batch is flushed, not as each
record is logged.

Without configuration, events at INFO and above go to **stdout**. This default is
retained for compatibility; configure a stderr sink for diagnostic-only output.
A file sink rotates at **10 MB** and keeps **five archives** by default. Set
`max_bytes = 0` to disable size rotation and `retention_count` explicitly when
retention requirements differ.

`process_safe = true` serializes complete file batches and rotation with a sidecar
lock. Enable it only when multiple Python processes write the same file: it has
unavoidable synchronization overhead. The default is the lowest-latency,
single-process path; threads are already serialized by Loglyte's dispatcher.

A file sink keeps its log file open between batches and checks on every batch that the
path still names that file. If the log is renamed (logrotate's default) or deleted, the
sink starts a new file. If it is truncated in place (`copytruncate`), the sink keeps
appending at the new end of the file. `copytruncate` itself can still lose what is
written between its copy and its truncate, whoever the writer is.

Set `capture_warnings = true` in `[loglyte]` to route Python warnings through the same
configured sinks. Gzip compression runs when a file rotates, as part of the batch write
that triggered the rotation -- on the background writer, not in a logging call.

### Flushing

A logging call only appends the record to an in-memory buffer. A single background
writer thread renders and writes batches -- including file rotation, gzip compression
and sink retries -- so that work never runs inside a logging call. The writer starts
on the first logged record and writes a batch when:

- the buffer reaches `flush_threshold` records (the writer is woken at once),
- a record at or above `urgent_level` is logged (`ERROR` by default; the writer is
  woken at once, so errors are not held back by batching),
- `flush_interval` seconds pass,
- `logger.shutdown()` runs, `SINK.flush()` is called, or Python exits normally.

`SINK.flush()` returns once everything logged before the call has been written. It asks
the writer to do it rather than writing alongside it. `SINK.flush(timeout=2.0)`
returns `True` when its target records have been processed, or `False` when the
wait expires; a timed-out batch can still finish later. Calling flush with a timeout
starts a writer even when periodic flushing is disabled. Success means processing
finished, not that every sink succeeded: inspect `SINK.health()` for sink failures.

`configure(block_timeout=False)` restores an unlimited backpressure wait;
`None` leaves the current setting unchanged. `FileSink(idle_timeout=30)` releases
its handle after that idle period, checked by the periodic writer. This also lets
pending gzip archives be compressed when the last writer becomes idle.

With `flush_interval = 0` there is no background thread: the logging call that reaches
`flush_threshold` writes the batch itself. Urgent records only wake a writer thread, so
without one they wait for the threshold, `flush()` or exit, as in 1.x. That suits short
CLI scripts. It can also suit a CPU-bound batch job that does little besides logging:
under the GIL a background writer competes with such a producer for the interpreter,
so its occasional worst-case call can be slower, though the typical call is faster.

A backlog is written in slices of at most `max(flush_threshold, 1000)` records, so no
single sink call grows with the backlog.

Rotated files are named `<log>.<timestamp>.<token>`, for example
`app.log.2026-08-10_14-03-01.9f2c7ab4`, with `.gz` appended when compression is on. The
token keeps rotations unique when several land in the same second. `retention_count`
only ever counts and deletes files matching that exact pattern, so a neighbouring
`app.log.audit` or `app.log.backup` is never touched.

When several processes write one file, `process_safe = true` is the recommended
setting: it serializes whole batches and rotation across processes, and it is required
on Windows, which can reject a rotation while another writer holds the file open.

Without it, on Linux and macOS, rotation still loses no records written by loglyte.
Uncompressed, a late write follows the renamed file into its archive. With gzip, each
writer registers on the log while it points at it (a shared file lock, released
automatically if the process dies), and a rotated file is compressed only once no
writer is still attached -- by the rotating writer if it can, otherwise by the last
writer to let go, or by a later rotation. So an uncompressed archive can appear briefly
next to the `.gz` ones. Limits:

- Only loglyte writers are tracked. A program outside loglyte that appends to the log
  can lose a write that lands after the file was compressed.
- A writer that stops logging but stays alive keeps its claim, so that archive stays
  uncompressed until it logs again or its sink is closed (the dispatcher closes sinks
  when it stops, including at exit).
- File locks on network filesystems such as NFS may not behave this way;
  `process_safe` depends on them too. Where the filesystem refuses file locks
  altogether, a gzip sink falls back to compressing at rotation without tracking.

## Integrations and escape hatches

`get_logger(name)`, `catch()`, `configure()`, and custom sinks remain available for
libraries and advanced integrations, but they are not the recommended application
workflow. `logger.exception("message")` records a caught exception at `ERROR`;
`logger.shutdown()` flushes on controlled worker/service shutdown.

`catch()` is deliberately retained for the distinct case where a background boundary
must selectively report and suppress an expected exception type:

```python
from loglyte import catch


@catch(ValueError, reraise=False, message="optional sync failed")
def sync_optional_resource(): ...
```

To collect standard-library logs from dependencies, install the bridge once at startup:

```python
from loglyte.stdlib import install

install(level="INFO")
```

## Delivery guarantees

**Order.** Records are written in the order they were accepted, in every sink. If one
call to `logger.info("purchase order")` returns before another
`logger.info("purchase complete")` starts, in any thread, then "purchase order" is
written first. This holds across batches and explicit flushes, and when a sink logs
while it writes: such a record goes out with a later batch and never overtakes the
batch being written.

Each record carries a sequence number, `seq`, assigned as it is accepted. JSON and
logfmt output include it (text output does not), and custom sinks and filters find it
at `record[5]`. Timestamps are reported exactly as measured: the wall clock can step
backwards, and loglyte never adjusts a timestamp to make a file look ordered. To
recover the acceptance order within one dispatcher, sort by `seq`, not by time.
Sequence numbers start again for each dispatcher/process; they do not order a file
shared by multiple processes. A gap can mean overflow, a sink filter, sampling,
rate limiting, or a failed write.

**Back-pressure.** The buffer holds `capacity` records (100,000 by default). When
producers outpace the sinks and it fills, `overflow_policy` decides:

| policy | behaviour when full |
| --- | --- |
| `block` (default) | The logging call waits until the writer makes room. Nothing is lost. `block_timeout` bounds the wait; a record that times out is dropped and reported. |
| `drop_newest` | The incoming record is dropped. What was logged first survives, so a cause is never kept without what came before it. |
| `drop_oldest` | The oldest buffered record is evicted. Recent records survive, but an effect can be kept after its cause was dropped. |

Every drop is announced in-band by a `WARNING` record placed where the gap is, with
the count and the first and last dropped `seq`. `SINK.health()` exposes queue depth
(`buffered_records`, `peak_buffered_records`), time producers spent blocked
(`blocked_pushes_total`, `blocked_seconds_total`), drops, and sink failures.

A hard kill can lose records still buffered in memory; `urgent_level` keeps that
window short for the records that matter most.

Retries provide **at-least-once attempts**, not exactly-once output. A sink that
accepts part of a batch and then fails can receive those records again on retry.
Continued failures can still lose records; the health counters report failures.

Structured values are held by reference until rendered, preserving the existing
low-cost producer behavior. For an audit snapshot of mutable data, log an explicit
copy: `logger.info("cart at checkout", cart=copy.deepcopy(cart))`. Later mutations
otherwise appear in the record. Scalars such as strings and integers are immutable.

On POSIX, `fork()` waits for the global writer to finish its in-flight write before
forking, including a slow sink. This prevents inheriting locked file resources.
Prefer spawning processes when a bounded process-start time matters.

## Performance

Loglyte includes a benchmark suite that runs the same logging work through Loglyte,
the standard library, Loguru and structlog, and checks that every library wrote every
record. Numbers depend on the machine, so none are quoted here until they are recorded
on a documented benchmark machine. To measure on your own machine, and to tell machine
noise from a real change with a calibrated baseline, see
[benchmarks/RESULTS.md](benchmarks/RESULTS.md).

## Development

```bash
uv sync
uv run pytest
uv run ruff check .
```

A source-only ZIP can run the test suite without Git history. The paired-worktree
integration test skips in that environment; revision comparisons require a real
checkout. Do not initialize Git merely to run tests from an exported tree.

## License

MIT License. See [LICENSE](LICENSE).

## Synthetic test data

All email addresses and credential-like values in the tests and benchmarks are
fictional fixtures used to verify redaction. `ada@example.test` is a dummy email
address; values such as `secret`, `abc`, and `hunter2` are dummy strings and do not
authenticate to any service. No live credentials are required for these fixtures.
