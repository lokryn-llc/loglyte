"""Local baseline diagnostics and paired revision comparisons; no remote operations."""

from __future__ import annotations

import json
import math
import statistics
import subprocess
import tempfile
from pathlib import Path

from benchmarks import calibration as cal


def assumptions(path: Path) -> str:
    baseline = cal._validated(json.loads(path.read_text(encoding="utf-8")))
    rows = []
    for case in baseline["cases"]:
        values = [math.log(value) for value in case["run_medians_ns"]]
        mean = statistics.fmean(values)
        m2 = statistics.fmean((v - mean) ** 2 for v in values)
        skew = statistics.fmean((v - mean) ** 3 for v in values) / m2**1.5 if m2 else 0
        kurtosis = statistics.fmean((v - mean) ** 4 for v in values) / m2**2 - 3 if m2 else 0
        passes = case.get("passes_ns", [])
        within = [statistics.stdev(math.log(v) for v in run) for run in passes if len(run) > 1]
        rows.append(
            {
                "case": f"{case['group']} / {case['label']}",
                "runs": len(values),
                "log_skew": skew,
                "log_excess_kurtosis": kurtosis,
                "between_run_log_sd": statistics.stdev(values),
                "mean_within_run_log_sd": statistics.fmean(within) if within else None,
            }
        )
    return json.dumps(
        {
            "note": "Descriptive diagnostics, not a normality proof. Small samples cannot establish tail behavior.",
            "shared_movement": cal.shared_movement(
                [c["run_medians_ns"] for c in baseline["cases"]]
            ),
            "cases": rows,
        },
        indent=2,
    )


def _revision_run(checkout: Path, mode: str, cases: list, *, passes: int, budget_s: float):
    import sys

    with tempfile.TemporaryDirectory(prefix="loglyte-paired-run-") as tmp:
        spec, out = Path(tmp) / "spec.json", Path(tmp) / "out.json"
        spec.write_text(
            json.dumps({"mode": mode, "cases": cases, "passes": passes, "budget_s": budget_s})
        )
        # Keep the harness identical on both sides. Only loglyte comes from the
        # selected revision; otherwise a harness change can masquerade as a speedup.
        bootstrap = """import importlib.util, pathlib, runpy, sys
root = pathlib.Path(sys.argv[1])
sys.argv = ['benchmarks.calibration', *sys.argv[2:]]
spec = importlib.util.spec_from_file_location('benchmarks', root/'__init__.py', submodule_search_locations=[str(root)])
package = importlib.util.module_from_spec(spec)
sys.modules['benchmarks'] = package
spec.loader.exec_module(package)
import loglyte
assert pathlib.Path(loglyte.__file__).resolve().is_relative_to(pathlib.Path.cwd().resolve()), 'runtime did not come from the requested worktree'
runpy.run_module('benchmarks.calibration', run_name='__main__')
"""
        proc = subprocess.run(
            [sys.executable, "-c", bootstrap, str(Path(__file__).parent), str(spec), str(out)],
            cwd=checkout,
            text=True,
            capture_output=True,
            timeout=600,
        )
        if proc.returncode or not out.is_file():
            raise cal.CalibrationError(f"paired process failed: {proc.stderr[-2000:]}")
        values = json.loads(out.read_text())["cases"]
        errors = cal._failures(values)
        if errors:
            raise cal.CalibrationError("; ".join(errors))
        return values


def paired(
    base: str,
    candidate: str,
    *,
    runs: int = cal.CHECK_RUNS,
    budget_s: float = 0.3,
    results_dir: Path = cal.RESULTS_DIR,
    targets=cal.SUBSET,
) -> str:
    """Alternate AB/BA in disposable local worktrees, using paired log differences."""
    if runs < 3:
        raise cal.CalibrationError("paired comparison needs at least three runs")
    if not (cal.REPO_ROOT / ".git").exists():
        raise cal.CalibrationError(
            "paired comparisons require a Git checkout; source-only archives have no revision history"
        )
    revisions = [
        subprocess.check_output(
            ["git", "rev-parse", "--verify", f"{rev}^{{commit}}"], cwd=cal.REPO_ROOT, text=True
        ).strip()
        for rev in (base, candidate)
    ]
    created = []
    with tempfile.TemporaryDirectory(prefix="loglyte-paired-") as tmp:
        try:
            for i, rev in enumerate(revisions):
                checkout = Path(tmp) / str(i)
                subprocess.run(
                    ["git", "worktree", "add", "--detach", str(checkout), rev],
                    cwd=cal.REPO_ROOT,
                    capture_output=True,
                    check=True,
                )
                created.append(checkout)
            spec = [{"group": t.group, "label": t.label} for t in targets]
            sized = _revision_run(created[0], "size", spec, passes=3, budget_s=budget_s)
            spec = [{**case, "records": sized[i]["records"]} for i, case in enumerate(spec)]
            history = [[], []]
            for k in range(runs):
                for index in (0, 1) if k % 2 == 0 else (1, 0):
                    history[index].append(
                        _revision_run(
                            created[index], "run", spec, passes=cal.PASSES, budget_s=budget_s
                        )
                    )
            comparisons = []
            for i, target in enumerate(targets):
                deltas = [
                    math.log(cal._median_ns(history[1][k][i]) / cal._median_ns(history[0][k][i]))
                    for k in range(runs)
                ]
                delta, sd = statistics.fmean(deltas), statistics.stdev(deltas)
                bound = max(
                    math.log1p(cal.MIN_CHANGE),
                    cal.t_quantile(1 - cal.ALPHA, runs - 1) * sd / math.sqrt(runs),
                )
                comparisons.append(
                    {
                        "case": target.name,
                        "control": target.control,
                        "change": math.expm1(delta),
                        "log_bound": bound,
                        "verdict": "regression"
                        if delta > bound
                        else "improvement"
                        if delta < -bound
                        else "within noise",
                    }
                )
            drift = any(c["control"] and c["verdict"] != "within noise" for c in comparisons)
            regression = any(not c["control"] and c["verdict"] == "regression" for c in comparisons)
            status = "machine-drift" if drift else "regression" if regression else "ok"
            results_dir.mkdir(parents=True, exist_ok=True)
            path = results_dir / "paired.json"
            path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "machine": cal.machine(),
                        "harness_git": cal.git_revision(),
                        "status": status,
                        "would_exit": 2 if drift else 1 if regression else 0,
                        "revisions": revisions,
                        "runs": runs,
                        "order": "alternating AB/BA",
                        "cases": comparisons,
                    },
                    indent=2,
                )
                + "\n"
            )
            return str(path)
        finally:
            for checkout in reversed(created):
                subprocess.run(
                    ["git", "worktree", "remove", str(checkout)],
                    cwd=cal.REPO_ROOT,
                    capture_output=True,
                    check=True,
                )
