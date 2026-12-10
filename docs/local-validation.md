# Local validation — November 15, 2026

Scope: the local `codex/local-loglyte-development` branch. No push, release,
remote workflow dispatch or package publication is part of this work.

## Correctness and compatibility

The suite covers all six review findings and the TODO's runtime changes: explicit
positional logger injection, scoped caller metadata, supplied tracebacks, Python
3.10 warnings-as-errors, explicit generator rejection, pre-fork writer joining,
bounded flushes, reconfiguration, weak path locks and idle resource release.

Generator functions are rejected deliberately rather than wrapping iteration with
a scope that leaks across yields. Mutable values retain the existing reference
semantics; callers must copy audit snapshots. Retry semantics are explicitly
at-least-once attempts because a generic sink cannot undo a partially accepted batch.

The final implementation passes 598 tests in every tested configuration below.
The runtime changes are in `c11b069`; later commits tighten benchmark environment
metadata and make the paired harness identical on both sides.
Linux runs in a local Docker container. Windows is configured in CI but has no local
host here; no Windows execution is claimed. Free-threaded validation is against the
installed 3.14.0rc2 build, not every later free-threaded release.

## Benchmark checks and decisions

The expanded quick suite completed 193 cases with no unexpected count, redaction,
format or loss problems. Cases include fresh imports/TOML startup, four spawned
processes sharing a file, three overload policies, an actually blocked producer,
three failure policies, 1/2/4/8 threads, full-buffer memory and concurrent requests.
JSON records parse; logfmt validates complete key/value coverage. Thread exceptions
now fail the harness result. This quick run validates behavior, not speed claims.

A short `--tier core` and isolated `--results-dir` keep routine verification small.
Full saved runs have schema/comparability checks. Intentional loss/failure cases are
explicit; unexpected issues still fail. There is no known-bug suppression list.

Five check runs replace three: at K=10, the sampling factor falls from
`sqrt(1/10 + 1/3) = 0.658` to `sqrt(1/10 + 1/5) = 0.548`, about 17% lower, at the
cost of two extra runs. Joint controls preserve within-run covariance; a synthetic
regression test demonstrates a shared slowdown that individual controls miss.
Paired AB/BA worktrees address session drift without claiming it has disappeared.
Distribution diagnostics report observed skew, tails and shared movement without
claiming a small sample proves normality.

The full factorial follow-up separates selected pair interactions. Its first quick
run was visibly noisy; pair estimates alone cannot establish whether historical
lack-of-fit was interaction or drift. Use stable repeated runs or the paired mode
before attributing a change. No automatic claim of causation is made.

Performance decisions: selected decorator arguments now use precomputed positions
and defaults; context merges once. Public and internal scopes are class-based.
The stdlib bridge rejects disabled levels before field/traceback work. Logfmt retains
correct per-value escaping and the shared encoder. Error boundaries retain identity,
traceback and re-raise semantics; their extra work is measured rather than hidden.
CPU-bound logging still has an explicit synchronous option. The native spike is
scoped separately; no framework, native backend or mandatory dependency was added.

## Evidence location

Local raw reports, logs and reproduction checks are under
`work/loglyte-todo-2026-11-15/` in the local Lokryn workspace.
Baselines stay in gitignored `benchmarks/baselines/`. Machine details in those files
are not published. This document reports only coarse machine/interpreter context.

## Final validation results

| Environment | Result |
| --- | --- |
| macOS ARM64, CPython 3.10.18 | 598 passed |
| macOS ARM64, CPython 3.11.13 | 598 passed |
| macOS ARM64, CPython 3.12.11 | 598 passed |
| macOS ARM64, CPython 3.13.7 | 598 passed |
| macOS ARM64, CPython 3.14.6 | 598 passed |
| macOS ARM64, CPython 3.14.0rc2 free-threaded | 598 passed |
| Local Linux ARM64 container, CPython 3.12 | 598 passed |

Ruff lint, formatting (60 Python files), whitespace checks and parsing both CI YAML
files passed. `uv build` produced a source distribution and wheel. A fresh wheel
installation outside the checkout exercised bound location fields, positional logger
injection, resetting backpressure, bounded flushing and both JSON records. The first
wheel smoke invocation hit uv's cached earlier 2.0.0 build; refreshing that package
installed and verified the rebuilt wheel. No release or upload occurred.

The full quick suite passed all 193 cases. The 30-case core tier took about three
seconds in this run. A separate 20-case free-threaded run passed with metadata
confirming the GIL was disabled. Its release-candidate interpreter version differs
from the regular interpreter, so this is not a controlled claim about GIL speedups.
The temporary Linux validation container and paired worktrees were removed.

## Clean-commit measurements

Both calibration sessions used ten fresh processes, ten timed passes per case and
an explicitly recorded 0.05-second sizing budget. Record counts were frozen for
subsequent checks. Floors make some passes longer. Mac baseline: `c11b069`; Linux
baseline: `07346cf`. These commits have the same runtime implementation; the latter
adds GIL-state benchmark metadata. No dirty-code override was used.

| Session | Run-to-run log-noise SD | Five-run check |
| --- | --- | --- |
| Mac | 0.75–3.62% across the 11 cases | Same-commit threaded cost +3.5%, confirmed by the advisory check; other cases within noise |
| Local Linux container | 0.56–56.78%; threading was the noisiest case | Machine drift: a stdlib control moved, making Loglyte verdicts unreliable |

These are measurements of these sessions, not guarantees of baseline sensitivity.
The container shares the host and was not an isolated reference machine. The Mac's
same-commit warning demonstrates that repeated confirmation does not remove all
scheduler/session effects. The raw verdicts were preserved, not suppressed or
recalibrated until they passed. Future use of absolute baselines must account for
these limitations; the default check remains advisory.

A five-pair AB/BA check on the Mac (`e2f9cea` versus itself) found every selected case
within noise. A separate five-pair comparison of `f5bf0e1` versus `e2f9cea` used the
same current harness and verified the runtime came from the selected worktree:

| Case | Paired change in time per record | Verdict |
| --- | --- | --- |
| Empty harness control | +0.8% | Within noise |
| stdlib fields control | -0.7% | Within noise |
| Loglyte threaded | -2.1% | Within noise |
| Loglyte logfmt | +2.2% | Within noise |
| Decorated function with selected argument binding | -32.0% | Improvement beyond its paired bound |

Negative means lower cost. This supports the precomputed binding change for this
case; it does not imply a 32% application-wide speedup. The unchanged threaded A/A
result also cautions against attributing the absolute-baseline warning to a source
regression. Paired results, baseline assumption diagnostics, complete raw samples,
health metrics and functional reports remain available locally for inspection.
