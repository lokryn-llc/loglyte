"""Command line: ``uv run python -m benchmarks [--quick] [--only LAYER|GROUP ...]``.

``--calibrate`` records this machine's baseline and ``--check`` compares with it; see
``benchmarks.calibration``.
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import tempfile
import time
from pathlib import Path

from benchmarks import calibration
from benchmarks.adapters import restore_stdlib_switches
from benchmarks.features import analyse_features
from benchmarks.groups import GROUP_NAMES, build_groups
from benchmarks.harness import LAYERS, Result, Sizing, measure
from benchmarks.report import markdown_report, problems, terminal_summary
from benchmarks.storage import KEEP_RUNS, RESULTS_DIR, environment, load_previous, save_run

REPS = 5
QUICK = Sizing(fixed=2_000)
QUICK_REPS = 2


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def _positive_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number) or not number > 0:
        raise argparse.ArgumentTypeError("must be a positive number")
    return number


def _ambient_config() -> str | None:
    """Loglyte loads these at import; a benchmark must not depend on them."""
    if os.environ.get("LOGLYTE_CONFIG"):
        return "LOGLYTE_CONFIG is set"
    if (Path.cwd() / "loglyte.toml").is_file():
        return f"{Path.cwd() / 'loglyte.toml'} exists"
    return None


def _progress(done: int, total: int, label: str) -> None:
    if sys.stderr.isatty():
        sys.stderr.write(f"\r\x1b[K[{done}/{total}] {label}")
        sys.stderr.flush()


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="python -m benchmarks",
        description="Benchmark loglyte against stdlib logging, Loguru and structlog.",
    )
    parser.add_argument(
        "--budget",
        type=_positive_float,
        default=Sizing.budget_s,
        metavar="SECONDS",
        help="target duration of one timed pass; cases are sized to it (default: %(default)s)",
    )
    parser.add_argument(
        "--records",
        type=_positive_int,
        metavar="N",
        help="use exactly N records for every case instead of sizing by budget",
    )
    parser.add_argument("--reps", type=_positive_int, default=REPS)
    parser.add_argument(
        "--quick",
        action="store_true",
        help=f"smoke test of the harness: {QUICK.fixed:,} records, {QUICK_REPS} reps",
    )
    parser.add_argument(
        "--only",
        nargs="+",
        choices=(*LAYERS, *GROUP_NAMES),
        metavar="LAYER|GROUP",
        help=f"run only these layers ({', '.join(LAYERS)}) or groups",
    )
    parser.add_argument(
        "--results-dir",
        type=Path,
        default=RESULTS_DIR,
        help="output directory; existing runs elsewhere are untouched",
    )
    parser.add_argument(
        "--tier",
        choices=("core", "all"),
        default="all",
        help="core is a short functional subset; all includes every experiment",
    )
    parser.add_argument(
        "--enforce",
        action="store_true",
        help="fail --check on a confirmed regression, error or unavailable baseline",
    )
    parser.add_argument(
        "--assumptions",
        type=Path,
        metavar="BASELINE_JSON",
        help="describe a baseline's measured distributions and shared movement",
    )
    parser.add_argument(
        "--compare",
        nargs=2,
        metavar=("BASE_REV", "CANDIDATE_REV"),
        help="alternate two local git revisions with frozen counts",
    )
    baseline = parser.add_argument_group(
        "baseline",
        "Noise-calibrated comparison with this machine's own baseline. Baselines are local "
        "files in benchmarks/baselines/ (gitignored).",
    )
    mode = baseline.add_mutually_exclusive_group()
    mode.add_argument(
        "--calibrate",
        action="store_true",
        help="record this machine's baseline: the calibration subset, --runs times "
        f"(default {calibration.CALIBRATION_RUNS}) in fresh processes",
    )
    mode.add_argument(
        "--check",
        action="store_true",
        help=f"compare with the baseline (--runs default {calibration.CHECK_RUNS}); writes "
        f"benchmarks/results/{calibration.VERDICT_FILE} and never fails the run",
    )
    baseline.add_argument(
        "--runs", type=_positive_int, metavar="N", help="runs for --calibrate or --check"
    )
    baseline.add_argument(
        "--baseline",
        default="default",
        metavar="NAME",
        help="baseline name, e.g. a release (default: %(default)s)",
    )
    baseline.add_argument(
        "--replace", action="store_true", help="let --calibrate overwrite an existing baseline"
    )
    baseline.add_argument(
        "--allow-dirty",
        action="store_true",
        help="let --calibrate record uncommitted code (the baseline matches no commit)",
    )
    args = parser.parse_args()

    if args.assumptions or args.compare:
        from benchmarks.comparison import assumptions, paired

        if args.assumptions:
            print(assumptions(args.assumptions))
            return 0
        saved = paired(
            *args.compare,
            runs=args.runs or calibration.CHECK_RUNS,
            budget_s=args.budget,
            results_dir=args.results_dir,
        )
        print(saved)
        if args.enforce:
            import json

            return json.loads(Path(saved).read_text())["would_exit"]
        return 0

    if args.enforce and not args.check:
        parser.error("--enforce needs --check")
    if args.calibrate or args.check:
        clashing = [
            flag
            for flag, used in (
                ("--quick", args.quick),
                ("--only", args.only),
                ("--records", args.records),
                ("--reps", args.reps != REPS),
            )
            if used
        ]
        if args.check and args.budget != Sizing.budget_s:
            clashing.append("--budget (a check reuses the baseline's record counts)")
        if clashing:
            parser.error(f"{', '.join(clashing)} cannot be combined with --calibrate/--check")
    elif args.runs or args.replace or args.allow_dirty or args.baseline != "default":
        parser.error("--runs, --baseline, --replace and --allow-dirty need --calibrate or --check")

    ambient = _ambient_config()
    if ambient:
        print(f"Refusing to run: {ambient}; it would change loglyte's behaviour.", file=sys.stderr)
        return 2

    if args.calibrate:
        return _calibrate(args)
    if args.check:
        return _check(args)

    if args.quick:
        sizing, reps = QUICK, QUICK_REPS
    else:
        sizing, reps = Sizing(budget_s=args.budget, fixed=args.records), args.reps
    groups = build_groups()
    if args.tier == "core":
        core = {"overhead", "filtered", "fields", "json", "callpath", "backpressure", "functional"}
        groups = tuple(g for g in groups if g.name in core)
    if args.only:
        wanted = set(args.only)
        groups = tuple(
            g for g in groups if g.name in wanted or g.layer in wanted or g.name == "overhead"
        )

    env = environment(sizing, reps, args.quick)
    previous = load_previous(env, args.results_dir)
    total = sum(len(group.cases) for group in groups)
    if not sizing.fixed:
        # warm-up + timed passes (+ latency pass), each about one budget long
        passes = sum(len(g.cases) * (reps + 1 + g.latency) for g in groups)
        estimate = passes * sizing.budget_s / 60
        print(
            f"{total} cases, estimated {estimate:.0f}-{estimate * 1.5:.0f} min "
            "(cases slower than the budget at their minimum size take longer)",
            file=sys.stderr,
        )
    started = time.monotonic()
    results: list[Result] = []
    try:
        with tempfile.TemporaryDirectory(prefix="loglyte-bench-") as tmp:
            for group in groups:
                for case in group.cases:
                    _progress(len(results) + 1, total, f"{group.name} / {case.label}")
                    results.append(measure(group, case, sizing, reps, Path(tmp)))
    finally:
        env["duration_s"] = time.monotonic() - started
        restore_stdlib_switches()
        if sys.stderr.isatty():
            sys.stderr.write("\r\x1b[K")

    analysis = analyse_features(results)
    print(terminal_summary(groups, results, env, previous, analysis))
    report = markdown_report(groups, results, env, previous, analysis)
    saved = save_run(env, results, analysis, report, args.results_dir)
    try:
        shown = saved.relative_to(Path.cwd())
    except ValueError:
        shown = saved
    print(f"Report: {shown}  (JSON alongside; last {KEEP_RUNS} runs kept)")
    return 1 if problems(results) else 0


def _note(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def _calibrate(args: argparse.Namespace) -> int:
    try:
        path, baseline = calibration.calibrate(
            name=args.baseline,
            runs=args.runs or calibration.CALIBRATION_RUNS,
            budget_s=args.budget,
            replace_existing=args.replace,
            allow_dirty=args.allow_dirty,
            progress=_note,
        )
    except calibration.CalibrationError as exc:
        print(f"Calibration failed: {exc}", file=sys.stderr)
        return 1
    print(calibration.calibration_summary(path, baseline))
    return 0


def _check(args: argparse.Namespace) -> int:
    """Always exits 0: the verdict file carries ``would_exit`` for a future CI gate."""
    try:
        report = calibration.check(
            name=args.baseline,
            runs=args.runs or calibration.CHECK_RUNS,
            progress=_note,
            results_dir=args.results_dir,
        )
    except calibration.CalibrationError as exc:
        print(f"Check failed: {exc}", file=sys.stderr)
        return 1 if args.enforce else 0
    print(calibration.check_summary(report))
    if args.enforce and report["status"] in ("no-baseline", "not-comparable", "machine-drift"):
        return 2
    return report["would_exit"] if args.enforce else 0


if __name__ == "__main__":
    sys.exit(main())
