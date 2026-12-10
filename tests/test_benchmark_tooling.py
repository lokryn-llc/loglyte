"""Outcome checks for benchmark isolation, content checks, and calibration diagnostics."""

import json
import math
import subprocess
import sys
from pathlib import Path

import pytest

from benchmarks import calibration
from benchmarks.comparison import assumptions, paired
from benchmarks.harness import Case, Group, Run, Sizing, measure, valid_logfmt
from benchmarks.operations import operational_groups
from benchmarks.storage import Previous, environment, load_previous, save_run


@pytest.mark.parametrize(
    "text,valid",
    [
        ('key="space and \\"quotes\\"" count=1', True),
        ("a=1 b=true", True),
        ('a="unterminated', False),
        ("not a field", False),
        ("a=1 garbage", False),
    ],
)
def test_logfmt_validation_covers_the_entire_line(text, valid):
    assert valid_logfmt(text) is valid


def test_harness_rejects_malformed_json(tmp_path):
    def prepare(path):
        return Run(lambda i: None, lambda: Path(path).write_text("{broken}\n"))

    case = Case("broken", prepare, output_format="json", min_records=1)
    result = measure(
        Group("content", "content", (case,), latency=False), case, Sizing(fixed=1), 1, tmp_path
    )
    assert result.error and "JSONDecodeError" in result.error


def test_thread_failure_reaches_the_result(tmp_path):
    def fail(i):
        raise ValueError("worker failed")

    case = Case("thread failure", lambda path: Run(fail, lambda: None))
    result = measure(
        Group("thread", "thread", (case,), threads=2, latency=False),
        case,
        Sizing(fixed=2),
        1,
        tmp_path,
    )
    assert result.error and "worker failed" in result.error


def test_cli_smoke_writes_only_the_selected_results_directory(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "benchmarks",
            "--quick",
            "--only",
            "filtered",
            "--results-dir",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        timeout=45,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    saved = list(tmp_path.glob("bench-*.json"))
    assert len(saved) == 1
    data = json.loads(saved[0].read_text())
    assert data["schema_version"] == 2
    assert all(not row["issues"] and not row["error"] for row in data["results"])
    assert saved[0].with_suffix(".md").exists()


def test_previous_results_refuse_an_old_schema(tmp_path):
    env = environment(Sizing(fixed=1), 1, True)
    save_run(env, [], None, "report", tmp_path)
    assert load_previous(env, tmp_path).name != Previous().name
    incompatible = {**env, "schema_version": 0}
    assert "not comparable" in load_previous(incompatible, tmp_path).name


def test_joint_controls_detect_common_shift_hidden_by_individual_noise():
    cases = [
        {
            "control": True,
            "run_medians_ns": [math.exp(sign * 0.2) for sign in (-1, 1, -1, 1, -1, 1)],
        },
        {
            "control": True,
            "run_medians_ns": [math.exp(sign * 0.2) for sign in (1, -1, 1, -1, 1, -1)],
        },
    ]
    history = [
        [
            {"group": "control", "label": str(i), "error": None, "issues": [], "passes_ns": [1.1]}
            for i in range(2)
        ]
        for _ in range(5)
    ]
    assert calibration._joint_controls(cases, history).verdict == "regression"
    assert (
        calibration.compare(
            [math.log(n) for n in cases[0]["run_medians_ns"]], [math.log(1.1)] * 5
        ).verdict
        == "within noise"
    )


def test_assumption_report_uses_recorded_runs(tmp_path):
    data = {
        "machine": {},
        "method": {"passes": 2},
        "cases": [
            {
                "group": "x",
                "label": "y",
                "control": False,
                "records": 1,
                "centre_ns": 2,
                "run_medians_ns": [1, 2, 3],
                "passes_ns": [[1, 2], [2, 3], [3, 4]],
            }
        ],
    }
    path = tmp_path / "baseline.json"
    path.write_text(json.dumps(data))
    report = json.loads(assumptions(path))
    assert report["cases"][0]["runs"] == 3
    assert report["cases"][0]["mean_within_run_log_sd"] > 0


@pytest.mark.skipif(
    not (calibration.REPO_ROOT / ".git").exists(), reason="source export has no Git history"
)
def test_paired_comparison_runs_two_real_local_revisions(tmp_path):
    result = Path(
        paired(
            "HEAD",
            "HEAD",
            runs=3,
            budget_s=0.002,
            results_dir=tmp_path,
            targets=(
                calibration.Target("overhead", "empty loop", True),
                calibration.Target("filtered", "loglyte"),
            ),
        )
    )
    data = json.loads(result.read_text())
    assert data["revisions"][0] == data["revisions"][1]
    assert len(data["cases"]) == 2 and data["runs"] == 3
    assert data["order"] == "alternating AB/BA"


@pytest.mark.parametrize(
    "name", ["backpressure", "failure-policy", "memory", "functional", "async-web"]
)
def test_operational_groups_keep_expected_records(tmp_path, name):
    group = next(g for g in operational_groups() if g.name == name)
    for case in group.cases:
        result = measure(group, case, Sizing(fixed=256), 1, tmp_path)
        assert result.error is None, result.error
        assert result.issues == [], result.issues


def test_idle_file_releases_a_rotation_claim(tmp_path):
    from loglyte import FileSink

    path = str(tmp_path / "idle.log")
    sink = FileSink(path, idle_timeout=1, max_bytes=0)
    sink.write_batch([(0, "INFO", "test", "event", {})])
    sink.close_idle(sink._last_write + 2)
    assert sink._handle is None
    sink.write_batch([(0, "INFO", "test", "after idle", {})])
    sink.close()
    assert "after idle" in Path(path).read_text()


def test_enforced_check_rejects_a_missing_baseline(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "benchmarks",
            "--check",
            "--baseline",
            "review-nonexistent-baseline",
            "--enforce",
            "--results-dir",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == 2
    assert json.loads((tmp_path / "verdict.json").read_text())["status"] == "no-baseline"


def test_retry_after_partial_delivery_is_at_least_once(lab):
    from tests.support import RecordingSink

    class Partial(RecordingSink):
        calls = 0

        def write_batch(self, items):
            self.calls += 1
            if self.calls == 1:
                super().write_batch(items[:1])
                raise OSError("connection failed after delivery")
            super().write_batch(items)

    d = lab.dispatcher(flush_interval=0, failure_policy="retry", retry_attempts=1, retry_backoff=0)
    sink = Partial()
    d.sinks = [sink]
    d.push("INFO", "first", "test")
    d.push("INFO", "second", "test")
    assert d.flush()
    assert sink.messages == ["first", "first", "second"]


def test_free_threaded_baselines_cannot_alias_regular_builds():
    info = calibration.machine()
    regular = calibration.machine_slug({**info, "gil_enabled": True})
    free = calibration.machine_slug({**info, "gil_enabled": False})
    assert regular != free and free.endswith("free-threaded")
    baseline = {
        "machine": {key: value for key, value in info.items() if key != "gil_enabled"},
        "method": calibration.method(),
    }
    assert "gil_enabled" in calibration.differences(baseline, {**info, "gil_enabled": False})[0]


def test_paired_comparison_reports_missing_git_history(tmp_path, monkeypatch):
    monkeypatch.setattr(calibration, "REPO_ROOT", tmp_path)
    with pytest.raises(calibration.CalibrationError, match="require a Git checkout"):
        paired("HEAD", "HEAD", results_dir=tmp_path)


def test_export_does_not_report_a_parent_repository_revision(tmp_path, monkeypatch):
    from benchmarks import storage

    monkeypatch.setattr(storage, "REPO_ROOT", tmp_path)
    assert storage.git_revision() == "unknown"
