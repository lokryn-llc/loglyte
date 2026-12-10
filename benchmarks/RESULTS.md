# Benchmarks: method and results

## Published results

No remote publication yet. The earlier Apple Silicon snapshot was recorded with the
pre-1.0 API and an older harness, and has been withdrawn. A new local validation and
paired comparison is recorded in [local validation](../docs/local-validation.md),
including same-commit noise warnings and platform limits. See
[Publishing a result](#publishing-a-result) before publishing elsewhere.

Until then, run the suite on your own machine: numbers only mean something next to
other numbers from the same machine.

## Running the benchmark

From the repository root:

```bash
uv run python -m benchmarks                  # everything; summary in the terminal
uv run python -m benchmarks --quick          # smoke test of the harness only
uv run python -m benchmarks --only features  # one layer, or named groups
```

Each run writes a Markdown report and JSON to `benchmarks/results/` (gitignored; the
newest three runs are kept). Its `spread` and `vs last run` columns are not
noise-calibrated: two runs of identical code can differ by far more than either
suggests. To tell a real change from machine noise, use a baseline.

## Baselines: machine noise vs a real change

```bash
uv run python -m benchmarks --calibrate      # once per machine (and per release)
uv run python -m benchmarks --check          # after a change
```

`--calibrate` runs a subset of 11 cases 10 times, each run in a fresh Python process,
and records every case's typical cost and its run-to-run noise. Three of the cases are
**controls** that run no loglyte code (the empty harness loop, stdlib `fields`, stdlib
`web-request`); the rest cover loglyte's common path, the discard path, JSON, threads,
exceptions, gzip rotation, a web-request workload and `@logger(bind=...)`. About 8
minutes on a 4-CPU container.

`--check` runs the same cases 5 times and classifies each one:

| verdict | meaning |
| --- | --- |
| within noise | the change is inside what identical code does on this machine |
| regression | slower beyond the noise, and still slower when re-run |
| improvement | faster beyond the noise, and still faster when re-run |
| error | the case failed to run or failed its record checks |

The overall status is `ok`, `regression`, `improvement`, `machine-drift` (a control
moved, so the machine is not in its calibrated state and loglyte verdicts are
unreliable), `error`, `no-baseline` or `not-comparable` (the machine, Python or method
differs from the baseline's). The terminal shows each case's change and its noise
limits. `benchmarks/results/verdict.json` holds the same, plus `would_exit`: 1 for
`regression` or `error`, otherwise 0. `--check` itself always exits 0 for now, so the
file is where a future CI gate would read the result.

### When to update a baseline

- **Required.** `--check` refuses to compare, and says why, when the CPU, core count,
  OS version or Python version differs from the baseline's, or when the harness method
  changed (timed passes, loglyte settings, or `SCHEMA_VERSION` in
  `benchmarks/calibration.py`). Recalibrate with `--calibrate --replace`.
- **Deliberate.** After accepting an intentional performance change (`--check` reports
  `improvement`, or a regression you chose to take), and at each release. Keep a named
  baseline per release with `--baseline v1.1`; named baselines are never rotated.
- **When the controls drift.** `machine-drift` on a rerun under normal conditions means
  the machine itself changed (updates, thermal state, background load). Recalibrate.
- **Never automatically.** Re-baselining after every run would let a slow creep through,
  a few percent at a time, each step inside the noise. A fixed baseline catches it.

`--calibrate` refuses uncommitted code, so a baseline always matches a commit;
`--allow-dirty` overrides that for throwaway baselines.

### Where baselines live and what they contain

Baselines are local: `benchmarks/baselines/<machine>/<name>.json`, gitignored, so
nothing about a machine reaches the repository unless someone adds it by hand. Each file
records the CPU model, core count, architecture, OS and its version, the Python version,
the loglyte commit, the date, the load average when calibration started, the method
settings, and per case: the frozen record count, every run's median, every pass, and
the centre and noise derived from them. It records no hostname, user name or file path,
and no tracebacks (errors abort calibration and are printed to the terminal only).

### Publishing a result

Publishing is a manual step. When recording results on a benchmark machine, choose
what to disclose; the suggested minimum is:

| item | example |
| --- | --- |
| CPU class | Apple silicon (arm64), or x86-64 |
| core count | 12 |
| OS family | macOS |
| Python | 3.13 (minor version) |
| loglyte commit and date | `abc1234`, 2026-11-20 |
| calibration | 10 runs, noise per case |

Exact OS and Python patch versions and CPU model are in the local baseline; leave them
out of anything public if the machine's patch level should stay private.

## Getting a stable run

- Mains power, not battery; laptops throttle on battery and when hot.
- Close other applications; no builds, indexing, backups or video calls.
- Same machine, same Python and same power mode between runs you compare.
- Let the machine idle for a minute first, and do not use it during the run.
- Calibrate and check under the same conditions. If `--calibrate` warns that cases
  are noisy (run-to-run sd above 15%), recalibrating under quieter conditions tightens
  every later check.

## Why the method is what it is

The baseline design follows from a noise study on a shared 4-CPU container: 11 cases,
10 fresh processes each, with 20 passes per case as the harness sized them and then 10
passes per case with record counts frozen. What we assumed, and what we measured:

| assumption | measured | so the harness |
| --- | --- | --- |
| Single pass times are normal | Right-skewed with heavy tails (skew 1.4-4.0, excess kurtosis 6-30); a Shapiro-Wilk test rejects normality for raw and log times in every case (p < 1e-4) | never tests single passes; summarises each run by its median |
| Passes within one run are independent | The run-to-run sd of a run's median was 0.9-3.5x what the spread within runs predicts; passes drift within a run | measures noise only between runs in fresh processes |
| Sizing each run from its warm-up is harmless | Record counts varied up to 6.6x between runs, and more records meant fewer ns per record (Spearman -0.5 to -0.9). Freezing counts lowered the noise of the run median in 11 of 11 cases (Wilcoxon p = 0.001), typically from 12.7% to 7.0% | freezes every case's record count at calibration |
| The best pass is the most stable number | With frozen counts the median of passes was steadier than the best in 10 of 11 cases (p = 0.03) | uses the median |
| One "machine speed" factor moves every case | Run-to-run changes of different cases were uncorrelated (mean correlation 0.01); dividing loglyte by stdlib from the same run increased the noise in every pair tried | gives every case its own threshold; uses controls only to detect drift |
| Run medians are normal on a log scale | Pooled over cases (n = 110): skew 0.12, excess kurtosis -0.42, Shapiro-Wilk p = 0.81, 2.7% beyond 2 sd (normal: 4.6%) | uses a Student-t bound on the log scale |

Noise per case, with frozen counts, was 3.5% (web-request) to 22.6% (threaded) between
runs on the container, so a 3-run check there detects regressions of about 7-22% in
most cases, 30% for gzip rotation and 50% for the threaded case. A quiet machine does
better; its calibration reports its own limits.

How a change is flagged: with K baseline runs and M check runs, a case's change is the
difference of the mean log run-median, and it is flagged beyond
`t(0.99, K-1) * sd * sqrt(1/K + 1/M)`, never below 2%. Student's t rather than the normal
is where the uncertainty of estimating `sd` from K runs enters (that uncertainty is
chi-square distributed: from 10 runs the true sd is between 0.69x and 1.83x the
estimate; from 5 runs, 0.60x to 2.87x). Each case has a 1% false-alarm rate per
direction before confirmation; a flagged case is then re-run M more times and only
counts if those re-runs, on their own, are beyond the same bound in the same direction.
The change reported is the estimate from both sets of runs.

### Validation on the container

The same container was far less steady when the tool itself was tested. Two
calibrations had cases moving together between runs (correlation 0.61 and 0.57, against
0.01 in the study: the host's speed changed by up to 2x for minutes at a time) and
run-to-run noise of 19-47%, so the 3-run limits were 42-140%. `--calibrate` flagged
both. With that baseline:

- **Unchanged code:** `ok`, although every case, controls included, ran 17-72% slower
  than the baseline. No false alarm, but also no sign that the whole machine had slowed.
- **A deliberate 5 us busy-wait per emitted record:** a confirmed `regression` in
  `fields` (+210%), `json` (+92%) and `threaded` (+258%). Missed: `rotation-gzip` and
  `callpath` (flagged, but their re-runs, +113% and +68%, fell just inside the limits)
  and `web-request` (+72% against a 100% limit). Correctly not flagged: `filtered`
  (the discard path skips the injected code), `exceptions` (the injection adds about 5%
  to a 100 us case) and all three controls.

On a machine that unsteady, the check stays quiet about noise and catches only large
changes; calibrate where the noise study's conditions hold (about 4-23% noise) to get
limits near 7-22%.

Limits of the evidence: one container, one day. Tails beyond about 2.5 sd could not be
seen with 10 runs per case (the confirmation re-run guards against them), drift over
days was not measured (the controls guard against it), and the study has not yet been
repeated on a desktop machine. Baseline files keep every pass of every run, so the
checks above can be repeated from any machine's baseline.

## Additional local tools

- `--quick --tier core` is the short functional smoke set; `--tier all` includes all
  193 cases, including process creation and the full factorial interaction follow-up.
- `--results-dir PATH` isolates reports, rotation and verdicts to that directory.
- `--check --enforce` returns 1 for a confirmed regression/error and 2 when a valid
  comparison cannot be made. Ordinary `--check` remains advisory for compatibility.
- `--compare BASE_REV CANDIDATE_REV --runs 5 --enforce` creates disposable local
  worktrees, freezes counts, alternates AB/BA, and compares paired log differences.
  `paired.json` records revisions, per-case differences and the verdict. The manual
  benchmark workflow uses this mode so hosted runners need no machine baseline.
  The current harness is identical on both sides and verifies that the runtime was
  imported from the selected worktree. Older revisions need compatible logging APIs,
  but do not need to contain the calibration runner.
- `--assumptions BASELINE_JSON` reports run-log skew/kurtosis, within/between-run
  spread and shared movement. These descriptive diagnostics do not prove normality.
- `feature-interactions` is a randomized full factorial over JSON, redaction, stream,
  colour and bind scope. Saved JSON reports every pair interaction independently;
  these estimates, like feature costs, remain sensitive to timing noise.

A joint control test preserves correlation by comparing the run-level geometric mean
of control costs. It reruns a flagged joint shift before marking machine drift.
This catches common movement that individual control bounds can miss. Five check
runs are the new default: `sqrt(1/K + 1/5)` is smaller than the three-run factor, at
an explicit runtime cost. Use paired comparisons when session drift dominates.

Expected overflow and failure experiments report their health counters as metrics;
expected drops do not fail their count checks. Unexpected failures in ordinary
benchmarks still fail. There is no blanket known-bug exemption. Every JSON/logfmt
micro/workload case is parsed after writing. The startup, memory and process groups
include the overhead named in their title and are not hot-path throughput estimates.
