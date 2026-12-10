"""Calibrated baselines: tell machine noise apart from a real change in loglyte.

``--calibrate`` runs a small subset of cases several times, each run in a fresh Python
process, and saves every case's typical cost and its run-to-run noise as this machine's
baseline. ``--check`` runs the same cases again and says, case by case, whether the
difference is within that noise. Baselines are local files (``benchmarks/baselines/``
is gitignored): they describe one machine and are only meaningful on it.

The method follows from a noise study on a shared container (see
``benchmarks/RESULTS.md``):

* Record counts are frozen at calibration. Letting every run size itself from its own
  warm-up made the per-record cost depend on the sizing, and frozen-count runs were
  less noisy in 11 of 11 cases.
* A run's number for a case is the median of its timed passes (per record). Single
  passes are right-skewed with heavy tails; the median of several passes is not, and it
  was steadier than the best pass once counts were frozen.
* Noise is measured between runs in fresh processes, never within one run: passes in
  one process are correlated, so their spread understated the run-to-run noise by up
  to 3.5x.
* Each case has its own threshold; one global percentage would be wrong for most of
  them. In the noise study cases did not drift together (mean correlation 0.01) and
  dividing by a reference case made the noise worse. Later calibrations on the same
  container did see whole runs move together (0.57-0.61); ``shared_movement`` reports
  that, and even then correcting by the controls helped some cases and hurt others.
* A change is flagged when it is outside a one-sided Student-t prediction bound on the
  log scale: ``t(1 - ALPHA, K - 1) * sd * sqrt(1/K + 1/M)`` for K baseline runs and M
  check runs. Student's t rather than the normal accounts for ``sd`` being estimated
  from only K runs.
* A flagged case is re-run, and the flag only counts if the re-run on its own is beyond
  the same limit in the same direction ("confirmed"). One disturbed set of runs, or a
  tail heavier than the study could see, cannot produce a verdict by itself.
* Control cases do not run loglyte code. If a control moves, the machine is not in the
  state it was calibrated in, and loglyte verdicts are reported as unreliable.

Bump ``SCHEMA_VERSION`` whenever a change alters how a case is timed or summarised, so
older baselines are refused instead of silently compared.
"""

from __future__ import annotations

import json
import math
import os
import platform
import re
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from benchmarks.adapters import LOGLYTE_SETTINGS, restore_stdlib_switches
from benchmarks.groups import build_groups
from benchmarks.harness import Case, Group, Sizing, measure
from benchmarks.storage import RESULTS_DIR, git_revision

SCHEMA_VERSION = 1

#: Default runs recorded by ``--calibrate`` (K) and by ``--check`` (M).
CALIBRATION_RUNS = 10
CHECK_RUNS = 5
#: Fewest calibration runs: the noise estimate needs at least two degrees of freedom.
MIN_CALIBRATION_RUNS = 3
#: Timed passes per case in one run; the run's number is their median.
PASSES = 10
#: Passes used to size each case before its record count is frozen.
SIZING_PASSES = 3

#: False-alarm rate per case and direction, before confirmation.
ALPHA = 0.01
#: Changes smaller than this are never flagged. The calibration measures noise within
#: one session; slow drift between sessions (OS updates, thermal state) is not in it.
MIN_CHANGE = 0.02
#: A case noisier than this between runs gets a warning after calibration.
NOISY_SD = 0.15
#: Cases moving together between calibration runs (mean pairwise correlation above
#: this) means the machine's own speed changed during calibration. The noise study
#: measured 0.01 on a steady machine; a calibration during shifting host load, 0.61.
SHARED_MOVEMENT = 0.3

REPO_ROOT = Path(__file__).resolve().parent.parent
BASELINE_DIR = REPO_ROOT / "benchmarks" / "baselines"
VERDICT_FILE = "verdict.json"

_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


@dataclass(frozen=True)
class Target:
    """One case of the calibration subset."""

    group: str
    label: str
    #: Runs no loglyte code, so it can only move if the machine changed.
    control: bool = False

    @property
    def name(self) -> str:
        return f"{self.group} / {self.label}"


#: Small enough to calibrate in minutes, broad enough to cover each mechanism: the
#: harness itself, stdlib controls, loglyte's common path, its discard path, JSON,
#: threads, exceptions, gzip rotation, a realistic workload and the decorator.
SUBSET = (
    Target("overhead", "empty loop", control=True),
    Target("fields", "stdlib", control=True),
    Target("web-request", "stdlib", control=True),
    Target("fields", "loglyte"),
    Target("filtered", "loglyte"),
    Target("json", "loglyte"),
    Target("threaded", "loglyte"),
    Target("exceptions", "loglyte"),
    Target("rotation-gzip", "loglyte"),
    Target("web-request", "loglyte"),
    Target("callpath", "@logger(bind=('i',)) function"),
)


class CalibrationError(Exception):
    """The calibration could not produce a trustworthy baseline."""


# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------


def _t_cdf(t: float, df: int) -> float:
    """Student-t CDF for an integer ``df``, from the closed form (Abramowitz & Stegun 26.7)."""
    theta = math.atan(abs(t) / math.sqrt(df))
    cos2 = math.cos(theta) ** 2
    if df % 2:
        term, total = 1.0, 1.0 if df > 1 else 0.0
        for k in range(3, df, 2):
            term *= (k - 1) / k * cos2
            total += term
        central = 2 / math.pi * (theta + math.sin(theta) * math.cos(theta) * total)
    else:
        term, total = 1.0, 1.0
        for k in range(2, df, 2):
            term *= (k - 1) / k * cos2
            total += term
        central = math.sin(theta) * total
    return 0.5 + math.copysign(central / 2, t)


def t_quantile(p: float, df: int) -> float:
    """The ``p`` quantile of Student's t with ``df`` degrees of freedom."""
    if not 0 < p < 1:
        raise ValueError("p must be between 0 and 1")
    if df < 1:
        raise ValueError("df must be at least 1")
    if p < 0.5:
        return -t_quantile(1 - p, df)
    low, high = 0.0, 1.0
    while _t_cdf(high, df) < p:
        high *= 2
    for _ in range(200):
        mid = (low + high) / 2
        low, high = (mid, high) if _t_cdf(mid, df) < p else (low, mid)
    return (low + high) / 2


def log_threshold(sd: float, baseline_runs: int, check_runs: int) -> float:
    """The largest log-change that is still within noise (one-sided, ``ALPHA``)."""
    spread = sd * math.sqrt(1 / baseline_runs + 1 / check_runs)
    bound = t_quantile(1 - ALPHA, baseline_runs - 1) * spread
    return max(bound, math.log1p(MIN_CHANGE))


@dataclass(frozen=True)
class Comparison:
    #: Relative change of the check's typical cost against the baseline's (+ is slower).
    change: float
    #: Smallest relative slow-down that counts as a regression.
    threshold: float
    #: The matching speed-up (negative); the bound is symmetric on the log scale.
    improvement_threshold: float
    verdict: str  # "within noise", "regression" or "improvement"


def compare(baseline_logs: Sequence[float], check_logs: Sequence[float]) -> Comparison:
    """Compare log run-medians from a check with those from the baseline."""
    if len(baseline_logs) < 2 or not check_logs:
        raise ValueError("need at least two baseline runs and one check run")
    centre = statistics.fmean(baseline_logs)
    sd = statistics.stdev(baseline_logs)
    limit = log_threshold(sd, len(baseline_logs), len(check_logs))
    delta = statistics.fmean(check_logs) - centre
    if delta > limit:
        verdict = "regression"
    elif delta < -limit:
        verdict = "improvement"
    else:
        verdict = "within noise"
    return Comparison(math.expm1(delta), math.expm1(limit), math.expm1(-limit), verdict)


def shared_movement(run_medians: Sequence[Sequence[float]]) -> float | None:
    """Mean pairwise correlation, across cases, of each run's deviation from the case mean.

    Near 0: cases wandered independently (ordinary noise). High: whole runs were slow or
    fast together, so the machine changed speed while it was being calibrated.
    """
    deviations = []
    for medians in run_medians:
        logs = [math.log(m) for m in medians]
        centre = statistics.fmean(logs)
        deviations.append([v - centre for v in logs])
    varying = [d for d in deviations if any(d)]
    if len(varying) < 2 or len(varying[0]) < 3:
        return None
    pairs = [statistics.correlation(a, b) for i, a in enumerate(varying) for b in varying[i + 1 :]]
    return statistics.fmean(pairs)


def detectable_change(sd: float, baseline_runs: int, check_runs: int = CHECK_RUNS) -> float:
    """Smallest slow-down a check of ``check_runs`` runs would flag."""
    return math.expm1(log_threshold(sd, baseline_runs, check_runs))


# ---------------------------------------------------------------------------
# Machine and baseline files
# ---------------------------------------------------------------------------


def _cpu_model() -> str:
    system = platform.system()
    try:
        if system == "Darwin":
            return subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                timeout=5,
                check=True,
            ).stdout.strip()
        if system == "Linux":
            with open("/proc/cpuinfo", encoding="utf-8") as cpuinfo:
                for line in cpuinfo:
                    if line.lower().startswith(("model name", "hardware", "cpu model")):
                        return line.split(":", 1)[1].strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return platform.processor() or "unknown"


def machine() -> dict[str, Any]:
    """What makes two baselines comparable. No hostname, user or path is recorded."""
    system = platform.system()
    if system == "Darwin":
        os_version = platform.mac_ver()[0]
    elif system == "Windows":
        os_version = platform.version()
    else:
        os_version = platform.release()
    return {
        "os": system,
        "os_version": os_version,
        "arch": platform.machine(),
        "cpu_model": _cpu_model(),
        "cpu_count": os.cpu_count(),
        "python": f"{platform.python_implementation()} {platform.python_version()}",
        "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(),
    }


def machine_slug(info: dict[str, Any]) -> str:
    """A readable directory name per machine and Python (the OS version is checked, not named)."""
    cpu = re.sub(r"\((r|tm)\)", "", str(info["cpu_model"]), flags=re.IGNORECASE)
    raw = f"{info['os']}-{info['arch']}-{cpu}-{info['cpu_count']}cpu-{info['python']}"
    if info.get("gil_enabled") is False:
        raw += "-free-threaded"
    return re.sub(r"[^a-z0-9.]+", "-", raw.lower()).strip("-")


def method(passes: int = PASSES) -> dict[str, Any]:
    """How runs are timed and summarised; a baseline recorded differently is refused."""
    return {
        "schema_version": SCHEMA_VERSION,
        "passes": passes,
        "statistic": "median of passes per run, ns per unit of work, compared on a log scale",
        "loglyte_settings": LOGLYTE_SETTINGS,
    }


def validate_name(name: str) -> str:
    if not _NAME.match(name):
        raise CalibrationError(
            f"baseline name {name!r} must be letters, digits, '.', '_' or '-' "
            "and start with a letter or digit"
        )
    return name


def baseline_path(name: str, baseline_dir: Path = BASELINE_DIR) -> Path:
    return baseline_dir / machine_slug(machine()) / f"{validate_name(name)}.json"


def differences(baseline: dict[str, Any], current_machine: dict[str, Any]) -> list[str]:
    """Why a baseline cannot be compared with this machine and harness; empty if it can."""
    found = []
    recorded = baseline.get("machine", {})
    for key, value in current_machine.items():
        # Legacy baselines predate free-threaded measurements and used normal
        # builds. Never silently compare those with a GIL-disabled interpreter.
        prior = recorded.get(key, True if key == "gil_enabled" else None)
        if prior != value:
            found.append(f"{key}: baseline {prior!r}, now {value!r}")
    recorded_method = baseline.get("method", {})
    for key, value in method(recorded_method.get("passes", PASSES)).items():
        if key != "statistic" and recorded_method.get(key) != value:
            found.append(f"method {key}: baseline {recorded_method.get(key)!r}, now {value!r}")
    return found


def _load_average() -> list[float] | None:
    try:
        return [round(x, 2) for x in os.getloadavg()]
    except (AttributeError, OSError):
        return None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Fresh-process runs
# ---------------------------------------------------------------------------


def resolve(targets: Iterable[Target]) -> list[tuple[Target, Group, Case]]:
    """Each target with its group and case; a renamed case is an error, not a skip."""
    groups = {group.name: group for group in build_groups()}
    resolved = []
    for target in targets:
        group = groups.get(target.group)
        case = next((c for c in group.cases if c.label == target.label), None) if group else None
        if case is None:
            raise CalibrationError(f"benchmark case {target.name!r} no longer exists")
        resolved.append((target, replace(group, latency=False), case))
    return resolved


def _worker(spec: dict[str, Any]) -> dict[str, Any]:
    """Runs inside the fresh process: size or time every case in ``spec``."""
    targets = [Target(c["group"], c["label"]) for c in spec["cases"]]
    records = {(c["group"], c["label"]): c.get("records") for c in spec["cases"]}
    out = []
    try:
        with tempfile.TemporaryDirectory(prefix="loglyte-calibrate-") as tmp:
            for target, group, case in resolve(targets):
                if spec["mode"] == "size":
                    sizing = Sizing(budget_s=spec["budget_s"])
                    result = measure(group, case, sizing, SIZING_PASSES, Path(tmp))
                    if result.times_s:
                        sized = sizing.records(
                            case, statistics.median(result.times_s), result.records
                        )
                        result.records = max(group.threads, sized // group.threads * group.threads)
                else:
                    fixed = Sizing(fixed=records[(target.group, target.label)])
                    result = measure(group, case, fixed, spec["passes"], Path(tmp))
                error = result.error.strip().splitlines()[-1] if result.error else None
                if result.error:
                    # The full traceback goes to the terminal only; it holds local paths.
                    print(f"{target.name}:\n{result.error}", file=sys.stderr)
                out.append(
                    {
                        "group": target.group,
                        "label": target.label,
                        "records": result.records,
                        "passes_ns": [t / result.records * 1e9 for t in result.times_s],
                        "issues": result.issues,
                        "error": error,
                    }
                )
    finally:
        restore_stdlib_switches()
    return {"cases": out}


def run_fresh(
    mode: str,
    cases: list[dict[str, Any]],
    *,
    passes: int = PASSES,
    budget_s: float = Sizing.budget_s,
) -> list[dict[str, Any]]:
    """One run in a fresh interpreter, so runs do not share process state."""
    with tempfile.TemporaryDirectory(prefix="loglyte-calibrate-run-") as tmp:
        spec_file, out_file = Path(tmp) / "spec.json", Path(tmp) / "out.json"
        spec = {"mode": mode, "cases": cases, "passes": passes, "budget_s": budget_s}
        spec_file.write_text(json.dumps(spec), encoding="utf-8")
        proc = subprocess.run(
            [sys.executable, "-m", "benchmarks.calibration", str(spec_file), str(out_file)],
            capture_output=True,
            text=True,
        )
        if proc.stderr:
            sys.stderr.write(proc.stderr)
        if proc.returncode != 0 or not out_file.is_file():
            raise CalibrationError(f"benchmark process exited with status {proc.returncode}")
        return json.loads(out_file.read_text(encoding="utf-8"))["cases"]


def _failures(results: list[dict[str, Any]]) -> list[str]:
    found = [f"{r['group']} / {r['label']}: {r['error']}" for r in results if r["error"]]
    found += [f"{r['group']} / {r['label']}: {i}" for r in results for i in r["issues"]]
    found += [
        f"{r['group']} / {r['label']}: no timed passes"
        for r in results
        if not r["error"] and not r["passes_ns"]
    ]
    return found


def _median_ns(result: dict[str, Any]) -> float:
    return statistics.median(result["passes_ns"])


# ---------------------------------------------------------------------------
# Calibrate
# ---------------------------------------------------------------------------

Progress = Callable[[str], None]


def _quiet(message: str) -> None:
    pass


def calibrate(
    *,
    name: str = "default",
    runs: int = CALIBRATION_RUNS,
    passes: int = PASSES,
    budget_s: float = Sizing.budget_s,
    targets: Sequence[Target] = SUBSET,
    baseline_dir: Path = BASELINE_DIR,
    replace_existing: bool = False,
    allow_dirty: bool = False,
    progress: Progress = _quiet,
) -> tuple[Path, dict[str, Any]]:
    """Record this machine's baseline; returns its path and contents."""
    if runs < MIN_CALIBRATION_RUNS:
        raise CalibrationError(f"calibration needs at least {MIN_CALIBRATION_RUNS} runs")
    path = baseline_path(name, baseline_dir)
    if path.exists() and not replace_existing:
        raise CalibrationError(
            f"a baseline named {name!r} already exists for this machine; updating it is a "
            "deliberate step, so pass --replace (or choose another --baseline name)"
        )
    git = git_revision()
    if "uncommitted" in git and not allow_dirty:
        raise CalibrationError(
            "the working tree has uncommitted changes, so the baseline would not match any "
            "commit; commit first, or pass --allow-dirty for a throwaway baseline"
        )
    resolve(targets)  # fail before spending minutes on a renamed case
    info, load = machine(), _load_average()
    started = time.monotonic()

    progress(f"sizing {len(targets)} cases (budget {budget_s:g} s per pass)")
    sized = run_fresh(
        "size", [{"group": t.group, "label": t.label} for t in targets], budget_s=budget_s
    )
    failures = _failures(sized)
    if failures:
        raise CalibrationError("sizing failed:\n  " + "\n  ".join(failures))
    frozen = [{"group": r["group"], "label": r["label"], "records": r["records"]} for r in sized]
    per_run = sum(_median_ns(r) * r["records"] * (passes + 1) for r in sized) / 1e9
    progress(f"{runs} runs of about {per_run:.0f} s each (plus process start-up)")

    history: list[list[dict[str, Any]]] = []
    for k in range(runs):
        progress(f"run {k + 1}/{runs}")
        results = run_fresh("run", frozen, passes=passes)
        failures = _failures(results)
        if failures:
            raise CalibrationError(f"run {k + 1} failed:\n  " + "\n  ".join(failures))
        history.append(results)

    cases = []
    for i, target in enumerate(targets):
        case_runs = [run[i] for run in history]
        medians = [_median_ns(r) for r in case_runs]
        logs = [math.log(m) for m in medians]
        cases.append(
            {
                "group": target.group,
                "label": target.label,
                "control": target.control,
                "records": frozen[i]["records"],
                "centre_ns": math.exp(statistics.fmean(logs)),
                "noise_sd": statistics.stdev(logs),
                "run_medians_ns": medians,
                "passes_ns": [r["passes_ns"] for r in case_runs],
            }
        )
    baseline = {
        "schema_version": SCHEMA_VERSION,
        "name": name,
        "recorded": _now(),
        "git": git,
        "machine": info,
        "method": method(passes),
        "sizing_budget_s": budget_s,
        "runs": runs,
        "duration_s": round(time.monotonic() - started, 1),
        "load_average_at_start": load,
        "shared_movement": shared_movement([c["run_medians_ns"] for c in cases]),
        "cases": cases,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(baseline, indent=2) + "\n", encoding="utf-8")
    return path, baseline


def calibration_summary(path: Path, baseline: dict[str, Any]) -> str:
    info = baseline["machine"]
    runs = baseline["runs"]
    out = [
        f"Baseline saved: {_shown(path)}",
        f"machine: {info['os']} {info['os_version']} | {info['arch']} | {info['cpu_model']} | "
        f"{info['cpu_count']} CPUs | {info['python']} | git {baseline['git']}",
        f"{runs} runs x {baseline['method']['passes']} passes in fresh processes, "
        f"{_elapsed(baseline['duration_s'])}",
        "",
        f"{'case':<44}{'records':>9}{'ns/unit':>11}{'noise sd':>10}"
        f"{'detectable, ' + str(CHECK_RUNS) + '-run check':>28}",
    ]
    noisy = []
    for case in baseline["cases"]:
        name = f"{case['group']} / {case['label']}" + (" (control)" if case["control"] else "")
        out.append(
            f"{name:<44}{case['records']:>9,}{case['centre_ns']:>11,.0f}"
            f"{case['noise_sd']:>10.1%}{detectable_change(case['noise_sd'], runs):>+28.0%}"
        )
        if case["noise_sd"] > NOISY_SD:
            noisy.append(name)
    out += [
        "",
        "noise sd: run-to-run standard deviation of the run medians (log scale, about the "
        "relative spread). detectable: the smallest slow-down a check would flag.",
    ]
    shared = baseline.get("shared_movement")
    if shared is not None and shared > SHARED_MOVEMENT:
        out.append(
            f"Whole runs were slow or fast together (cases moved with correlation "
            f"{shared:.2f}; a steady machine shows about 0): the machine's own speed changed "
            "during calibration, which widens every limit. Recalibrate (--replace) when "
            "the machine is steadier."
        )
    if noisy:
        out.append(
            f"Noisy on this machine (sd > {NOISY_SD:.0%}): {', '.join(noisy)}. Checks of these "
            "cases can only catch large changes; recalibrate under quieter conditions to "
            "tighten them."
        )
    return "\n".join(out)


# ---------------------------------------------------------------------------
# Check
# ---------------------------------------------------------------------------


@dataclass
class CaseVerdict:
    group: str
    label: str
    control: bool
    verdict: str  # within noise, regression, improvement, error
    baseline_ns: float | None = None
    check_ns: float | None = None
    change: float | None = None
    threshold: float | None = None
    improvement_threshold: float | None = None
    #: Check runs behind the verdict (more when a flag was re-run to confirm it).
    runs: int = 0
    #: The first-stage verdict when a re-run did not confirm it.
    unconfirmed: str | None = None
    #: The re-run's own change, when the case was flagged and re-run.
    rerun_change: float | None = None
    problems: list[str] = field(default_factory=list)

    @property
    def name(self) -> str:
        return f"{self.group} / {self.label}"


def exit_code_for(status: str) -> int:
    """What ``--check`` would exit with if regressions failed the run (they do not yet)."""
    return 1 if status in ("regression", "error") else 0


def _status(cases: list[CaseVerdict]) -> tuple[str, str]:
    errors = [c for c in cases if c.verdict == "error"]
    drifted = [c for c in cases if c.control and c.verdict in ("regression", "improvement")]
    regressions = [c for c in cases if not c.control and c.verdict == "regression"]
    improvements = [c for c in cases if not c.control and c.verdict == "improvement"]
    if errors:
        return "error", f"{len(errors)} case(s) failed to run or failed their checks"
    if drifted:
        return "machine-drift", (
            "control case(s) that run no loglyte code moved beyond their noise ("
            + ", ".join(c.name for c in drifted)
            + "): the machine is not in the state it was calibrated in, so loglyte verdicts "
            "are unreliable. Rerun under the calibration conditions, or recalibrate."
        )
    if regressions:
        return "regression", "confirmed regression in " + ", ".join(c.name for c in regressions)
    if improvements:
        return "improvement", (
            "confirmed improvement in "
            + ", ".join(c.name for c in improvements)
            + "; recalibrate (--calibrate --replace) once the change is accepted"
        )
    return "ok", "every case is within its noise threshold"


def _classify(case: dict[str, Any], runs: list[dict[str, Any]]) -> CaseVerdict:
    verdict = CaseVerdict(case["group"], case["label"], case["control"], "error")
    verdict.baseline_ns = case["centre_ns"]
    verdict.runs = len(runs)
    problems = _failures(runs)
    if problems:
        verdict.problems = problems
        return verdict
    logs = [math.log(_median_ns(r)) for r in runs]
    result = compare([math.log(m) for m in case["run_medians_ns"]], logs)
    verdict.check_ns = math.exp(statistics.fmean(logs))
    verdict.change = result.change
    verdict.threshold = result.threshold
    verdict.improvement_threshold = result.improvement_threshold
    verdict.verdict = result.verdict
    return verdict


def check(
    *,
    name: str = "default",
    runs: int = CHECK_RUNS,
    baseline_dir: Path = BASELINE_DIR,
    results_dir: Path | None = None,
    progress: Progress = _quiet,
) -> dict[str, Any]:
    """Compare this checkout with the machine's baseline; writes and returns the verdict."""
    path = baseline_path(name, baseline_dir)
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "recorded": _now(),
        "git": git_revision(),
        "baseline": {"name": name, "file": f"{path.parent.name}/{path.name}"},
        "runs": runs,
        "cases": [],
        "differences": [],
    }
    if not path.is_file():
        report["status"] = "no-baseline"
        report["message"] = (
            f"no baseline named {name!r} for this machine; record one with --calibrate"
        )
        return _finish(report, results_dir)
    try:
        baseline = _validated(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        report["status"] = "error"
        report["message"] = (
            f"the baseline file could not be read ({exc.__class__.__name__}: {exc}); "
            "recalibrate with --calibrate --replace"
        )
        return _finish(report, results_dir)
    report["baseline"].update(
        git=baseline.get("git"), recorded=baseline.get("recorded"), runs=baseline.get("runs")
    )
    found = differences(baseline, machine())
    if found:
        report["status"] = "not-comparable"
        report["differences"] = found
        report["message"] = (
            "the baseline was recorded under different conditions; recalibrate with "
            "--calibrate --replace"
        )
        return _finish(report, results_dir)

    try:
        verdicts = _check_runs(baseline, runs, progress)
    except CalibrationError as exc:
        report["status"], report["message"] = "error", str(exc)
        return _finish(report, results_dir)
    report["cases"] = [asdict(v) for v in verdicts]
    report["status"], report["message"] = _status(verdicts)
    return _finish(report, results_dir)


_CASE_KEYS = ("group", "label", "control", "records", "centre_ns", "run_medians_ns")


def _validated(baseline: Any) -> dict[str, Any]:
    """The parsed baseline, if it has everything a check reads; ``ValueError`` otherwise."""
    if (
        not isinstance(baseline, dict)
        or not isinstance(baseline.get("cases"), list)
        or not baseline["cases"]
    ):
        raise ValueError("no non-empty list of cases")
    if not isinstance(baseline.get("machine"), dict):
        raise ValueError("no machine description")
    if not isinstance(baseline.get("method"), dict) or "passes" not in baseline["method"]:
        raise ValueError("no method passes")
    passes = baseline["method"]["passes"]
    if isinstance(passes, bool) or not isinstance(passes, int) or passes < 1:
        raise ValueError("method passes must be a positive integer")
    for case in baseline["cases"]:
        missing = [key for key in _CASE_KEYS if not isinstance(case, dict) or key not in case]
        if missing:
            raise ValueError(f"a case lacks {', '.join(missing)}")
        records = case["records"]
        if isinstance(records, bool) or not isinstance(records, int) or records < 1:
            raise ValueError("case records must be a positive integer")
        medians = case["run_medians_ns"]
        if not isinstance(medians, list) or len(medians) < 2:
            raise ValueError(f"{case['group']} / {case['label']} has fewer than two runs")
        if any(
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value <= 0
            for value in [case["centre_ns"], *medians]
        ):
            raise ValueError("case timings must be positive finite numbers")
    return baseline


def _joint_controls(cases, history):
    indices = [i for i, case in enumerate(cases) if case["control"]]
    if len(indices) < 2 or any(_failures([run[i]]) for run in history for i in indices):
        return None
    count = min(len(cases[i]["run_medians_ns"]) for i in indices)
    before = [
        statistics.fmean(math.log(cases[i]["run_medians_ns"][k]) for i in indices)
        for k in range(count)
    ]
    after = [statistics.fmean(math.log(_median_ns(run[i])) for i in indices) for run in history]
    return compare(before, after)


def _check_runs(baseline: dict[str, Any], runs: int, progress: Progress) -> list[CaseVerdict]:
    """Run the baseline's cases ``runs`` times, then re-run any flagged case to confirm it."""
    cases = baseline["cases"]
    resolve(Target(c["group"], c["label"]) for c in cases)
    spec = [{"group": c["group"], "label": c["label"], "records": c["records"]} for c in cases]
    passes = baseline["method"]["passes"]
    history: list[list[dict[str, Any]]] = []
    for k in range(runs):
        progress(f"run {k + 1}/{runs}")
        history.append(run_fresh("run", spec, passes=passes))
    verdicts = [_classify(c, [run[i] for run in history]) for i, c in enumerate(cases)]

    flagged = [i for i, v in enumerate(verdicts) if v.verdict in ("regression", "improvement")]
    if flagged:
        names = ", ".join(verdicts[i].name for i in flagged)
        confirm: list[list[dict[str, Any]]] = []
        for k in range(runs):
            progress(f"confirming {names}: run {k + 1}/{runs}")
            confirm.append(run_fresh("run", [spec[i] for i in flagged], passes=passes))
        for j, i in enumerate(flagged):
            first = verdicts[i]
            again = _classify(cases[i], [run[j] for run in confirm])
            # The verdict needs the re-run, on its own, to agree; one disturbed set of
            # runs cannot confirm itself. The change shown is the estimate from both sets.
            pooled = _classify(cases[i], [run[i] for run in history] + [run[j] for run in confirm])
            pooled.threshold = first.threshold
            pooled.improvement_threshold = first.improvement_threshold
            pooled.rerun_change = again.change
            if again.verdict == "error":
                pooled.verdict, pooled.problems = "error", again.problems
            elif again.verdict == first.verdict:
                pooled.verdict = first.verdict
            else:
                pooled.verdict, pooled.unconfirmed = "within noise", first.verdict
            verdicts[i] = pooled
    joint = _joint_controls(cases, history)
    if joint is not None and joint.verdict != "within noise":
        indices = [i for i, case in enumerate(cases) if case["control"]]
        controls = [cases[i] for i in indices]
        confirmation = [
            run_fresh("run", [spec[i] for i in indices], passes=passes) for _ in range(runs)
        ]
        again = _joint_controls(controls, confirmation)
        if again is not None and again.verdict == joint.verdict:
            verdicts.append(
                CaseVerdict(
                    "controls",
                    "joint geometric mean",
                    True,
                    joint.verdict,
                    baseline_ns=1.0,
                    check_ns=1.0 + joint.change,
                    change=joint.change,
                    threshold=joint.threshold,
                    improvement_threshold=joint.improvement_threshold,
                    runs=runs,
                    rerun_change=again.change,
                )
            )
    return verdicts


def _finish(report: dict[str, Any], results_dir: Path | None) -> dict[str, Any]:
    report["would_exit"] = exit_code_for(report["status"])
    if results_dir is None:
        results_dir = RESULTS_DIR
    results_dir.mkdir(parents=True, exist_ok=True)
    target = results_dir / VERDICT_FILE
    target.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    report["verdict_file"] = str(target)
    return report


def check_summary(report: dict[str, Any]) -> str:
    base = report["baseline"]
    out = [
        f"loglyte baseline check | baseline {base['file']}"
        + (
            f" (git {base.get('git')}, {str(base.get('recorded'))[:10]}, {base.get('runs')} runs)"
            if base.get("git")
            else ""
        ),
        f"now: git {report['git']} | {report['runs']} run{'s' if report['runs'] != 1 else ''}",
    ]
    if report["cases"]:
        out += [
            "",
            f"{'case':<44}{'baseline':>10}{'now':>10}{'change':>9}{'noise limits':>15}  verdict",
        ]
        for c in report["cases"]:
            name = f"{c['group']} / {c['label']}" + (" (control)" if c["control"] else "")
            if c["verdict"] == "error":
                out.append(f"{name:<44}{'':>44}  error: {'; '.join(c['problems'])}")
                continue
            verdict = c["verdict"]
            if c["unconfirmed"]:
                verdict += f" ({c['unconfirmed']} not confirmed: re-run {c['rerun_change']:+.0%})"
            elif c["rerun_change"] is not None:
                verdict += f" (confirmed: re-run {c['rerun_change']:+.0%})"
            out.append(
                f"{name:<44}{c['baseline_ns']:>10,.0f}{c['check_ns']:>10,.0f}"
                f"{c['change']:>+9.0%}{_limits(c):>15}  {verdict}"
            )
    for difference in report["differences"]:
        out.append(f"  differs: {difference}")
    out += [
        "",
        f"Verdict: {report['status'].upper()} - {report['message']}",
        f"(would exit {report['would_exit']} if enforced; details in "
        f"{_shown(Path(report['verdict_file']))})",
    ]
    return "\n".join(out)


def _limits(case: dict[str, Any]) -> str:
    return f"{case['threshold']:+.0%}/{case['improvement_threshold']:+.0%}"


def _shown(path: Path) -> str:
    try:
        return str(path.relative_to(Path.cwd()))
    except ValueError:
        return str(path)


def _elapsed(seconds: float) -> str:
    minutes, secs = divmod(round(seconds), 60)
    return f"{minutes}m {secs:02d}s" if minutes else f"{secs}s"


if __name__ == "__main__":
    _spec = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    Path(sys.argv[2]).write_text(json.dumps(_worker(_spec)), encoding="utf-8")
