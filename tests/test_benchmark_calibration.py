"""Calibrated baselines: the statistics, the verdict logic and the files they write."""

import json
import math
import random
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from benchmarks import calibration
from benchmarks.calibration import (
    ALPHA,
    MIN_CHANGE,
    SUBSET,
    CalibrationError,
    CaseVerdict,
    Target,
    compare,
    detectable_change,
    differences,
    exit_code_for,
    machine,
    machine_slug,
    method,
    t_quantile,
)

REPO_ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("p", "df", "expected"),
    [
        (0.95, 1, 6.3138),
        (0.99, 2, 6.9646),
        (0.99, 4, 3.7469),
        (0.975, 9, 2.2622),
        (0.99, 9, 2.8214),
        (0.995, 19, 2.8609),
        (0.975, 30, 2.0423),
        (0.99, 120, 2.3578),
    ],
)
def test_t_quantile_matches_published_tables(p, df, expected):
    assert t_quantile(p, df) == pytest.approx(expected, abs=5e-4)


def test_t_quantile_is_symmetric_and_rejects_bad_input():
    assert t_quantile(0.01, 9) == pytest.approx(-t_quantile(0.99, 9))
    assert t_quantile(0.5, 5) == pytest.approx(0.0, abs=1e-9)
    for p, df in ((0.0, 5), (1.0, 5), (0.9, 0)):
        with pytest.raises(ValueError):
            t_quantile(p, df)


def _logs(rng, centre, sd, n):
    return [rng.gauss(math.log(centre), sd) for _ in range(n)]


def test_compare_flags_large_changes_and_ignores_small_ones():
    rng = random.Random(3)
    baseline = _logs(rng, 1_000, 0.05, 10)
    centre = math.exp(sum(baseline) / len(baseline))
    slower = compare(baseline, [math.log(centre * 1.40)] * 3)
    assert slower.verdict == "regression"
    assert slower.change == pytest.approx(0.40, abs=1e-9)
    assert compare(baseline, [math.log(centre * 0.60)] * 3).verdict == "improvement"
    assert compare(baseline, [math.log(centre * 1.01)] * 3).verdict == "within noise"


def test_limits_are_symmetric_on_the_log_scale():
    result = compare([0.0, 0.1, -0.1, 0.05, -0.05], [0.0])
    assert (1 + result.threshold) * (1 + result.improvement_threshold) == pytest.approx(1.0)


def test_threshold_never_drops_below_the_floor():
    quiet = [math.log(1_000)] * 10  # no measured noise at all
    result = compare(quiet, [math.log(1_000 * (1 + MIN_CHANGE / 2))])
    assert result.threshold == pytest.approx(MIN_CHANGE)
    assert result.verdict == "within noise"
    assert compare(quiet, [math.log(1_000 * (1 + 2 * MIN_CHANGE))]).verdict == "regression"


def test_false_alarm_rate_matches_alpha_when_nothing_changed():
    """With normal run-to-run noise, identical code is flagged about ALPHA of the time."""
    rng = random.Random(11)
    trials, flagged = 20_000, 0
    for _ in range(trials):
        baseline = _logs(rng, 1_000, 0.10, 10)
        check = _logs(rng, 1_000, 0.10, 3)
        flagged += compare(baseline, check).verdict == "regression"
    assert 0.6 * ALPHA < flagged / trials < 1.5 * ALPHA


def test_shared_movement_tells_a_drifting_machine_from_ordinary_noise():
    rng = random.Random(2)
    independent = [[math.exp(rng.gauss(0, 0.1)) for _ in range(10)] for _ in range(8)]
    machine_speed = [rng.gauss(0, 0.3) for _ in range(10)]
    together = [[math.exp(m + rng.gauss(0, 0.05)) for m in machine_speed] for _ in range(8)]
    assert abs(calibration.shared_movement(independent)) < calibration.SHARED_MOVEMENT
    assert calibration.shared_movement(together) > 0.8
    assert calibration.shared_movement([[1.0, 2.0]]) is None  # one case: nothing to compare


def test_more_runs_detect_smaller_changes():
    assert detectable_change(0.1, 10, 3) < detectable_change(0.1, 5, 3)
    assert detectable_change(0.1, 10, 6) < detectable_change(0.1, 10, 3)
    assert detectable_change(0.0, 10, 3) == pytest.approx(MIN_CHANGE)


# ---------------------------------------------------------------------------
# Subset, machine and comparability
# ---------------------------------------------------------------------------


def test_every_subset_case_exists():
    resolved = calibration.resolve(SUBSET)
    assert len(resolved) == len(SUBSET)


def test_controls_run_no_loglyte_code():
    controls = [t for t in SUBSET if t.control]
    assert len(controls) >= 2
    assert all("loglyte" not in t.label for t in controls)


def test_renamed_case_is_an_error():
    with pytest.raises(CalibrationError, match="no longer exists"):
        calibration.resolve([Target("fields", "no-such-library")])


def test_machine_records_no_host_user_or_path():
    info = machine()
    assert set(info) == {
        "os",
        "os_version",
        "arch",
        "cpu_model",
        "cpu_count",
        "python",
        "gil_enabled",
    }
    text = json.dumps(info)
    assert socket.gethostname() not in text.split('"')
    assert str(Path.home()) not in text


def test_slug_is_a_safe_directory_name():
    slug = machine_slug(
        {
            "os": "Linux",
            "arch": "x86_64",
            "cpu_model": "Intel(R) Xeon(R) Processor @ 2.60GHz",
            "cpu_count": 4,
            "python": "CPython 3.12.3",
        }
    )
    assert slug == "linux-x86-64-intel-xeon-processor-2.60ghz-4cpu-cpython-3.12.3"


def test_differences_name_what_changed():
    current = machine()
    baseline = {"machine": {**current, "python": "CPython 3.0.0"}, "method": method()}
    found = differences(baseline, current)
    assert len(found) == 1 and found[0].startswith("python:")
    baseline = {"machine": current, "method": {**method(), "schema_version": 0}}
    assert [d.split(":")[0] for d in differences(baseline, current)] == ["method schema_version"]
    assert differences({"machine": current, "method": method()}, current) == []


def test_bad_baseline_name_is_refused(tmp_path):
    with pytest.raises(CalibrationError):
        calibration.baseline_path("../escape", tmp_path)


# ---------------------------------------------------------------------------
# Verdicts
# ---------------------------------------------------------------------------


def _verdict(verdict, control=False):
    return CaseVerdict("g", "l", control, verdict)


@pytest.mark.parametrize(
    ("verdicts", "status"),
    [
        (["within noise", "within noise"], "ok"),
        (["improvement", "within noise"], "improvement"),
        (["regression", "improvement"], "regression"),
        (["error", "regression"], "error"),
    ],
)
def test_status_priority(verdicts, status):
    assert calibration._status([_verdict(v) for v in verdicts])[0] == status


def test_a_moving_control_overrides_loglyte_verdicts():
    cases = [_verdict("regression"), _verdict("regression", control=True)]
    assert calibration._status(cases)[0] == "machine-drift"


def test_only_regressions_and_errors_would_fail_a_run():
    assert exit_code_for("regression") == 1
    assert exit_code_for("error") == 1
    for status in ("ok", "improvement", "machine-drift", "no-baseline", "not-comparable"):
        assert exit_code_for(status) == 0


# ---------------------------------------------------------------------------
# check(), with fake runs
# ---------------------------------------------------------------------------

CONTROL = Target("overhead", "empty loop", control=True)
LOGLYTE = Target("fields", "loglyte")


def _write_baseline(baseline_dir, name="default", noise=0.05):
    rng = random.Random(5)
    cases = []
    for target, centre in ((CONTROL, 100.0), (LOGLYTE, 5_000.0)):
        medians = [math.exp(v) for v in _logs(rng, centre, noise, 10)]
        cases.append(
            {
                "group": target.group,
                "label": target.label,
                "control": target.control,
                "records": 1_000,
                "centre_ns": centre,
                "noise_sd": noise,
                "run_medians_ns": medians,
            }
        )
    path = calibration.baseline_path(name, baseline_dir)
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "git": "abc1234",
                "recorded": "2026-01-01T00:00:00+00:00",
                "runs": 10,
                "machine": machine(),
                "method": method(),
                "cases": cases,
            }
        )
    )
    return path


def _fake_runs(monkeypatch, *factors_per_call):
    """Each call of run_fresh returns every case at its centre times the next factors."""
    calls = iter(factors_per_call)
    centres = {CONTROL.label: 100.0, LOGLYTE.label: 5_000.0}

    def run_fresh(mode, cases, *, passes=10, budget_s=0.3):
        factors = next(calls)
        return [
            {
                "group": c["group"],
                "label": c["label"],
                "records": c["records"],
                "passes_ns": [centres[c["label"]] * factors.get(c["label"], 1.0)] * passes,
                "issues": [],
                "error": None,
            }
            for c in cases
        ]

    monkeypatch.setattr(calibration, "run_fresh", run_fresh)


def _check(tmp_path, runs=1):
    return calibration.check(
        runs=runs, baseline_dir=tmp_path / "baselines", results_dir=tmp_path / "results"
    )


def _case(report, label):
    return next(c for c in report["cases"] if c["label"] == label)


def test_unchanged_code_is_ok(tmp_path, monkeypatch):
    _write_baseline(tmp_path / "baselines")
    _fake_runs(monkeypatch, {})
    report = _check(tmp_path)
    assert report["status"] == "ok" and report["would_exit"] == 0
    saved = json.loads((tmp_path / "results" / "verdict.json").read_text())
    assert saved["status"] == "ok"
    assert [c["verdict"] for c in saved["cases"]] == ["within noise", "within noise"]


def test_persistent_slowdown_is_a_confirmed_regression(tmp_path, monkeypatch):
    _write_baseline(tmp_path / "baselines")
    _fake_runs(monkeypatch, {LOGLYTE.label: 1.5}, {LOGLYTE.label: 1.5})
    report = _check(tmp_path)
    case = _case(report, LOGLYTE.label)
    assert case["verdict"] == "regression"
    assert case["runs"] == 2  # the flag was re-run before it counted
    assert case["unconfirmed"] is None
    assert case["rerun_change"] == pytest.approx(0.5, rel=0.05)
    assert report["status"] == "regression" and report["would_exit"] == 1


def test_one_disturbed_run_is_not_confirmed(tmp_path, monkeypatch):
    _write_baseline(tmp_path / "baselines")
    _fake_runs(monkeypatch, {LOGLYTE.label: 1.5}, {LOGLYTE.label: 0.9})
    report = _check(tmp_path)
    case = _case(report, LOGLYTE.label)
    assert case["verdict"] == "within noise"
    assert case["unconfirmed"] == "regression"
    assert report["status"] == "ok"


def test_a_large_outlier_cannot_confirm_itself(tmp_path, monkeypatch):
    """Three runs, one disturbed 2x; the clean re-runs decide, though the pooled mean is high."""
    _write_baseline(tmp_path / "baselines")
    _fake_runs(monkeypatch, {LOGLYTE.label: 2.0}, {}, {}, {}, {}, {})
    report = _check(tmp_path, runs=3)
    case = _case(report, LOGLYTE.label)
    assert case["change"] > case["threshold"]  # pooling alone would have confirmed it
    assert case["verdict"] == "within noise" and case["unconfirmed"] == "regression"


def test_improvement_needs_confirmation_too(tmp_path, monkeypatch):
    _write_baseline(tmp_path / "baselines")
    _fake_runs(monkeypatch, {LOGLYTE.label: 0.6}, {LOGLYTE.label: 0.6})
    report = _check(tmp_path)
    assert _case(report, LOGLYTE.label)["verdict"] == "improvement"
    assert report["status"] == "improvement" and report["would_exit"] == 0


def test_a_slower_machine_is_reported_as_drift(tmp_path, monkeypatch):
    _write_baseline(tmp_path / "baselines")
    slow = {CONTROL.label: 1.5, LOGLYTE.label: 1.5}
    _fake_runs(monkeypatch, slow, slow)
    report = _check(tmp_path)
    assert report["status"] == "machine-drift" and report["would_exit"] == 0


def test_failed_case_is_an_error_verdict(tmp_path, monkeypatch):
    _write_baseline(tmp_path / "baselines")

    def broken(mode, cases, *, passes=10, budget_s=0.3):
        raise CalibrationError("benchmark process exited with status 1")

    monkeypatch.setattr(calibration, "run_fresh", broken)
    report = _check(tmp_path)
    assert report["status"] == "error" and report["would_exit"] == 1


def test_missing_baseline_is_reported_not_raised(tmp_path):
    report = _check(tmp_path)
    assert report["status"] == "no-baseline" and report["would_exit"] == 0
    assert (tmp_path / "results" / "verdict.json").is_file()


def test_baseline_from_other_conditions_is_not_compared(tmp_path, monkeypatch):
    path = _write_baseline(tmp_path / "baselines")
    data = json.loads(path.read_text())
    data["machine"]["os_version"] = "0.0"
    path.write_text(json.dumps(data))
    monkeypatch.setattr(calibration, "run_fresh", None)  # must not run anything
    report = _check(tmp_path)
    assert report["status"] == "not-comparable"
    assert report["differences"][0].startswith("os_version:")


@pytest.mark.parametrize(
    "damage",
    [
        lambda path: path.write_text("{not json"),
        lambda path: path.write_text(json.dumps({"machine": machine()})),
        lambda path: path.write_text(
            json.dumps({"machine": machine(), "method": method(), "cases": [{"group": "x"}]})
        ),
    ],
    ids=["not-json", "no-cases", "truncated-case"],
)
def test_unreadable_baseline_is_an_error_verdict_not_a_crash(tmp_path, monkeypatch, damage):
    damage(_write_baseline(tmp_path / "baselines"))
    monkeypatch.setattr(calibration, "run_fresh", None)  # must not run anything
    report = _check(tmp_path)
    assert report["status"] == "error" and "could not be read" in report["message"]


# ---------------------------------------------------------------------------
# calibrate() guards and a real end-to-end run
# ---------------------------------------------------------------------------


def test_calibration_refuses_uncommitted_code(tmp_path, monkeypatch):
    monkeypatch.setattr(calibration, "git_revision", lambda: "abc1234 (uncommitted changes)")
    with pytest.raises(CalibrationError, match="uncommitted"):
        calibration.calibrate(baseline_dir=tmp_path)


def test_calibration_needs_enough_runs(tmp_path):
    with pytest.raises(CalibrationError, match="at least"):
        calibration.calibrate(runs=2, baseline_dir=tmp_path)


def test_calibration_does_not_overwrite_by_accident(tmp_path):
    _write_baseline(tmp_path)
    with pytest.raises(CalibrationError, match="--replace"):
        calibration.calibrate(baseline_dir=tmp_path, allow_dirty=True)


def _strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


def test_calibrate_then_check_end_to_end(tmp_path, monkeypatch):
    """Real fresh-process runs of two fast cases, at a tiny size."""
    monkeypatch.chdir(REPO_ROOT)
    targets = (CONTROL, Target("filtered", "loglyte"))
    path, baseline = calibration.calibrate(
        runs=3,
        passes=2,
        budget_s=0.005,
        targets=targets,
        baseline_dir=tmp_path / "baselines",
        allow_dirty=True,
    )
    assert [(c["group"], c["label"]) for c in baseline["cases"]] == [
        (t.group, t.label) for t in targets
    ]
    for case in baseline["cases"]:
        assert len(case["run_medians_ns"]) == 3
        assert all(len(passes) == 2 for passes in case["passes_ns"])
        assert case["records"] >= 1_000

    strings = list(_strings(json.loads(path.read_text())))
    assert socket.gethostname() not in strings
    for private in (str(Path.home()), str(tmp_path), tempfile.gettempdir()):
        assert not any(private in s for s in strings), private

    report = calibration.check(
        runs=1, baseline_dir=tmp_path / "baselines", results_dir=tmp_path / "results"
    )
    assert report["status"] in ("ok", "regression", "improvement", "machine-drift")
    assert {c["verdict"] for c in report["cases"]} <= {"within noise", "regression", "improvement"}


def test_cli_rejects_baseline_options_without_a_mode():
    proc = subprocess.run(
        [sys.executable, "-m", "benchmarks", "--runs", "3"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 2
    assert "need --calibrate or --check" in proc.stderr


def test_cli_rejects_a_budget_for_check():
    proc = subprocess.run(
        [sys.executable, "-m", "benchmarks", "--check", "--budget", "1"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 2
    assert "--budget" in proc.stderr


@pytest.mark.parametrize(
    "change",
    [
        lambda data: data.update(cases=[]),
        lambda data: data.update(machine=[]),
        lambda data: data["method"].update(passes=0),
        lambda data: data["cases"][0].update(records=0),
        lambda data: data["cases"][0].update(centre_ns=float("nan")),
        lambda data: data["cases"][0].update(run_medians_ns=[0, 0]),
        lambda data: data["cases"][0].update(run_medians_ns=[float("nan")] * 3),
    ],
    ids=[
        "empty-cases",
        "bad-machine",
        "no-passes",
        "no-records",
        "nan-centre",
        "zero-times",
        "nan-times",
    ],
)
def test_invalid_baseline_values_are_reported_before_running(tmp_path, monkeypatch, change):
    path = _write_baseline(tmp_path / "baselines")
    data = json.loads(path.read_text())
    change(data)
    path.write_text(json.dumps(data))
    monkeypatch.setattr(calibration, "run_fresh", None)
    report = _check(tmp_path)
    assert report["status"] == "error"
    assert report["would_exit"] == 1


def test_benchmark_settings_match_dispatcher_defaults():
    from benchmarks.adapters import LOGLYTE_SETTINGS
    from loglyte.sinks import DispatcherSink

    dispatcher = DispatcherSink()
    try:
        for name, value in LOGLYTE_SETTINGS.items():
            assert getattr(dispatcher, name) == value, name
    finally:
        dispatcher.stop(flush=False)
