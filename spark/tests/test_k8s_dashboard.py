"""infra/k8s/spark/school/dashboard: the two daily dashboard jobs (M2), checked offline."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

SCHOOL = Path(__file__).resolve().parents[2] / "infra" / "k8s" / "spark" / "school"
FOLDER = SCHOOL / "dashboard"
JOBS = {
    "cronjob-vessel-profiles.yaml": ("vessel-profiles", "40 0 * * *", "build_vessel_profiles.py"),
    "cronjob-dashboard-stats.yaml": ("dashboard-stats", "20 1 * * *", "build_dashboard_stats.py"),
}


def _cron(name: str) -> dict:
    return yaml.safe_load((FOLDER / name).read_text())


def _after(args: list[str], flag: str) -> str:
    return args[args.index(flag) + 1]


@pytest.mark.parametrize("file", sorted(JOBS))
def test_each_job_runs_once_a_day_in_its_own_pod_and_never_overlaps(file):
    name, schedule, script = JOBS[file]
    cron = _cron(file)
    spec = cron["spec"]
    job = spec["jobTemplate"]["spec"]
    pod = job["template"]["spec"]
    (container,) = pod["containers"]
    args = container["args"]
    env = {e["name"]: e for e in container["env"]}
    mounts = {m["mountPath"]: m["name"] for m in container["volumeMounts"]}
    volumes = {v["name"]: v for v in pod["volumes"]}

    assert (cron["metadata"]["name"], spec["schedule"], spec["timeZone"]) == (
        name, schedule, "Etc/UTC",
    )  # fmt: skip
    assert spec["concurrencyPolicy"] == "Forbid" and spec["suspend"] is False
    assert (spec["successfulJobsHistoryLimit"], spec["failedJobsHistoryLimit"]) == (3, 3)
    assert job["backoffLimit"] == 0 and job["activeDeadlineSeconds"] <= 3600
    assert (_after(args, "--master"), _after(args, "--deploy-mode")) == ("local[2]", "client")
    assert f"/opt/app/spark/jobs/{script}" in args and "--dry-run" not in args
    assert pod["automountServiceAccountToken"] is False and pod["enableServiceLinks"] is False
    assert env["CASSANDRA_PORT"]["value"] == "9042"
    assert env["HDFS_URI"]["valueFrom"]["configMapKeyRef"]["name"] == "spark-school-env"
    assert env["SPARK_LOCAL_DIRS"]["value"] == "/spark-local"
    claim = volumes[mounts["/spark-local"]]["ephemeral"]["volumeClaimTemplate"]["spec"]
    assert claim["storageClassName"] == "hostpath-custom"  # scratch never on the root disk
    assert (
        container["resources"]["requests"]["memory"] == container["resources"]["limits"]["memory"]
    )


def test_the_stats_job_reads_the_model_score_eta_uses():
    (score,) = yaml.safe_load((SCHOOL / "scheduled" / "cronjob-score-eta.yaml").read_text())[
        "spec"
    ]["jobTemplate"]["spec"]["template"]["spec"]["containers"]
    (stats,) = _cron("cronjob-dashboard-stats.yaml")["spec"]["jobTemplate"]["spec"]["template"][
        "spec"
    ]["containers"]
    assert _after(stats["args"], "--model") == _after(score["args"], "--model")


def test_the_profiles_run_before_the_stats_after_the_midnight_visits_refresh():
    refresh = yaml.safe_load((SCHOOL / "maintenance" / "cronjob-refresh-visits.yaml").read_text())
    assert refresh["spec"]["schedule"] == "10 */6 * * *"  # 00:10, 7 to 13 minutes on school
    profiles = _cron("cronjob-vessel-profiles.yaml")["spec"]
    minutes = lambda s: int(s.split()[1]) * 60 + int(s.split()[0])  # noqa: E731
    assert (
        10 + 15 <= minutes(profiles["schedule"]) < minutes(JOBS["cronjob-dashboard-stats.yaml"][1])
    )


def test_the_folder_has_its_own_image_pin_and_is_applied_on_its_own():
    folder = yaml.safe_load((FOLDER / "kustomization.yaml").read_text())
    school = yaml.safe_load((SCHOOL / "kustomization.yaml").read_text())
    assert folder["resources"] == list(JOBS)
    assert "components" not in folder  # not the shared ../image: the running jobs stay put
    (image,) = folder["images"]
    assert (image["name"], image["newName"]) == ("spark-jobs", "ghcr.io/vedat-esendag/spark-jobs")
    assert not [r for r in school["resources"] if "dashboard" in r]
