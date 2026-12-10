# Native core spike: scope and decision

Status: scoped, not part of the 2.0 implementation. Keep the standard-library Python
backend as the reference and default. Do not add a build system or native dependency
until paired measurements demonstrate a workload that warrants it.

The candidate experiment is limited to accepting scalar structured fields, buffering,
JSON encoding and one append-only file writer. Use a Rust/PyO3 extension in a separate
experimental checkout, never an alternative public logger API. Exclude rotation,
gzip, TOML parsing and custom callbacks from the first prototype. Time producer call
latency and end-to-end drain together; a fast enqueue with a slow drain is not a win.

Run the same frozen-count `fields`, `json`, `threaded`, `web-request` and `flush`
workloads on the Python backend, the native prototype and free-threaded Python.
Alternate revisions in the same session, preserve every record and compare p50,
p99.9, max, throughput and bytes held per queued record. Include normal I/O-bound
producers and logging-only loops; the GIL affects them differently.

Proceed only if a representative workload has a repeatable improvement outside its
paired noise bound, without a p99.9 regression or lost fields/records. Prefer a
substantial benefit (for example 2x writer throughput) before accepting platform
wheel maintenance. A speedup on an empty enqueue loop alone does not qualify.

Compatibility constraints:

- The Python tests remain the behavioral contract, including level checks, ordering,
  retries and shutdown. Native queue acceptance must define the same ordering point.
- Preserve 2.0 reference semantics for mutable Python values unless the caller opts
  into a snapshot. Do not silently convert objects at log time: that changes behavior.
- Custom renderers, filters, redactors and sinks stay on Python's callback path; do
  not call Python while holding native queue locks or after interpreter teardown.
- Audit fork/spawn and handle ownership separately. Never inherit a live native
  writer into a forked child. Validate failure and cancellation before performance.
- Document the wheel/build matrix, fallback behavior, free-threaded ABI and the cost
  of keeping two backends equivalent before any release decision.

The current backlog can be addressed without a native dependency: precomputed
argument bindings, one context merge, persistent file handles and the shared JSON
encoder already remove avoidable Python overhead. Measure those first.
