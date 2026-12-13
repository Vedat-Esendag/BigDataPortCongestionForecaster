"""infra/k8s/spark/school: settings the school cluster needs, checked without kubectl."""

from __future__ import annotations

from itertools import pairwise
from pathlib import Path

import yaml

K8S = Path(__file__).resolve().parents[2] / "infra" / "k8s"
SCHOOL = K8S / "spark" / "school"


def _pairs(path: Path, sep: str | None) -> dict[str, str]:
    lines = (line.strip() for line in path.read_text().splitlines())
    pairs = (line.split(sep, 1) for line in lines if line and not line.startswith("#"))
    return {key.strip(): value.strip() for key, value in pairs}


def test_spark_defaults_target_our_namespace_with_one_hdfs_copy():
    conf = _pairs(SCHOOL / "spark-defaults.conf", None)

    assert conf["spark.kubernetes.namespace"] == "bd-gr-05"
    assert conf["spark.kubernetes.authenticate.driver.serviceAccountName"] == "spark"
    assert conf["spark.hadoop.dfs.replication"] == "1"
    assert "spark.kubernetes.container.image" not in conf  # each pod passes its own image


def test_addresses_are_the_school_service_names():
    env = _pairs(SCHOOL / "school.env", "=")

    assert env == {
        "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
        "SCHEMA_REGISTRY_URL": "http://schema-registry:8081",
        "HDFS_URI": "hdfs://hdfs-namenode:8020",
    }


def test_the_two_recorders_differ_only_in_the_topic():
    position = (SCHOOL / "recorder-ais-position.yaml").read_text()
    static = (SCHOOL / "recorder-ais-static.yaml").read_text()

    def normalise(text: str, topic: str, other: str) -> str:
        text = text.replace(f"recorder-{other}.yaml", "recorder-OTHER.yaml")
        return text.replace(topic, "TOPIC").replace(topic.replace(".", "-"), "TOPIC")

    assert normalise(position, "ais.position", "ais-static") == normalise(
        static, "ais.static", "ais-position"
    )


def test_deploying_the_school_folder_runs_no_one_off_job():
    """The test Jobs live in one-off/, which school/ must not list: a deploy would run them."""
    kustomization = yaml.safe_load((SCHOOL / "kustomization.yaml").read_text())
    one_off = {path.name for path in (SCHOOL / "one-off").glob("job-*.yaml")}

    assert one_off == {
        "job-smoke-count.yaml",
        "job-send-fixtures.yaml",
        "job-lake-check.yaml",
        "job-scratch-check.yaml",
        "job-load-dma.yaml",
        "job-clean-dma.yaml",
        "job-week-count.yaml",
        "job-visits.yaml",
        "job-load-cassandra.yaml",
        "job-dma-history.yaml",
        "job-clean-dma-history.yaml",
        "job-eta-data.yaml",
        "job-train-eta.yaml",
        "job-eta-check.yaml",
        "job-score-eta.yaml",
        "job-eta-monthly.yaml",
    }
    assert not [r for r in kustomization["resources"] if "job-" in r or "one-off" in r]


SCRATCH = "/spark-local"


def _scratch_settings(conf: dict[str, str], role: str) -> dict[str, str]:
    prefix = f"spark.kubernetes.{role}.volumes.persistentVolumeClaim.spark-local-dir-1."
    return {k.removeprefix(prefix): v for k, v in conf.items() if k.startswith(prefix)}


def test_spark_pods_get_scratch_space_on_the_data_disk():
    """#22: temp and shuffle files on on-demand hostpath-custom claims, owned by the driver."""
    conf = _pairs(SCHOOL / "spark-defaults.conf", None)

    for role in ("driver", "executor"):
        assert _scratch_settings(conf, role) == {
            "options.claimName": "OnDemand",
            "options.storageClass": "hostpath-custom",
            "options.sizeLimit": "20Gi",
            "mount.path": SCRATCH,
            "mount.readOnly": "false",
        }
        assert conf[f"spark.{role}.defaultJavaOptions"] == f"-Djava.io.tmpdir={SCRATCH}"
    assert conf["spark.kubernetes.driver.ownPersistentVolumeClaim"] == "true"
    assert conf["spark.kubernetes.driver.reusePersistentVolumeClaim"] == "true"
    assert conf["spark.kubernetes.driverEnv.TMPDIR"] == SCRATCH
    assert conf["spark.executorEnv.TMPDIR"] == SCRATCH


def test_local_overlay_uses_the_same_scratch_mount_on_kinds_storage_class():
    school = _pairs(SCHOOL / "spark-defaults.conf", None)
    local = _pairs(K8S / "overlays" / "local" / "spark-defaults.conf", None)

    for role in ("driver", "executor"):
        expected = _scratch_settings(school, role)
        # Spark creates an on-demand claim only when both are set, so neither may be left out.
        expected["options.storageClass"] = "standard"
        expected["options.sizeLimit"] = "5Gi"
        assert _scratch_settings(local, role) == expected


def _pod_specs(path: Path) -> list[dict]:
    docs = [d for d in yaml.safe_load_all(path.read_text()) if d]
    jobs = [d["spec"]["jobTemplate"] for d in docs if d["kind"] == "CronJob"]
    workloads = [d for d in docs if d["kind"] in ("StatefulSet", "Job")] + jobs
    return [d["spec"]["template"]["spec"] for d in workloads]


def test_spark_drivers_in_their_own_pod_mount_scratch_on_the_data_disk():
    """The recorders (client mode) and lake-check (local mode) are pods Spark does not create."""
    paths = [
        SCHOOL / "recorder-ais-position.yaml",
        SCHOOL / "recorder-ais-static.yaml",
        SCHOOL / "one-off" / "job-lake-check.yaml",
        SCHOOL / "one-off" / "job-week-count.yaml",
        SCHOOL / "one-off" / "job-dma-history.yaml",
        SCHOOL / "scheduled" / "cronjob-score-eta.yaml",
    ]
    for path in paths:
        (spec,) = _pod_specs(path)
        (container,) = spec["containers"]
        env = {e["name"]: e.get("value") for e in container["env"]}
        mounts = {m["mountPath"]: m["name"] for m in container["volumeMounts"]}
        volumes = {v["name"]: v for v in spec["volumes"]}

        assert env["SPARK_LOCAL_DIRS"] == SCRATCH, path.name
        assert env["TMPDIR"] == SCRATCH, path.name
        claim = volumes[mounts[SCRATCH]]["ephemeral"]["volumeClaimTemplate"]["spec"]
        assert claim["storageClassName"] == "hostpath-custom", path.name


def test_the_dma_loader_runs_from_a_configmap_and_writes_nothing_to_its_disk():
    (spec,) = _pod_specs(SCHOOL / "one-off" / "job-load-dma.yaml")
    (container,) = spec["containers"]
    script = container["command"][-1]
    volumes = {v["name"]: v for v in spec["volumes"]}
    (mount,) = [m for m in container["volumeMounts"] if script.startswith(m["mountPath"])]

    assert container["image"] == "spark-jobs"  # the image already on the node
    assert volumes[mount["name"]]["configMap"]["name"] == "load-dma-script"
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    assert spec["automountServiceAccountToken"] is False


def test_the_dma_cleaning_job_runs_in_cluster_mode_with_explicit_sizes():
    (spec,) = _pod_specs(SCHOOL / "one-off" / "job-clean-dma.yaml")
    (container,) = spec["containers"]
    args = container["args"]
    confs = dict(args[i + 1].split("=", 1) for i, a in enumerate(args[:-1]) if a == "--conf")

    assert spec["serviceAccountName"] == "spark"
    assert "--deploy-mode" not in args  # cluster mode from spark-defaults.conf
    assert {"spark.driver.memory", "spark.executor.memory", "spark.executor.instances"} <= set(
        confs
    )
    assert confs["spark.kubernetes.driverEnv.HDFS_URI"] == "$(HDFS_URI)"
    assert args[args.index("--py-files") + 1] == "local:///opt/app/spark/dist/common.zip"
    assert "local:///opt/app/spark/jobs/clean_dma.py" in args


DAY_JOBS = {
    "job-load-dma.yaml": "load",
    "job-clean-dma.yaml": "submit",
    "job-week-count.yaml": "count",
    "job-dma-history.yaml": "history",
    "job-clean-dma-history.yaml": "submit",
    "job-eta-data.yaml": "submit",
}


def test_the_days_jobs_take_their_days_from_dma_from_and_to_not_from_the_file():
    """run-dma.sh sets DMA_FROM / DMA_TO; nobody edits days into the YAML."""
    for name, container_name in DAY_JOBS.items():
        (job,) = [d for d in yaml.safe_load_all((SCHOOL / "one-off" / name).read_text()) if d]
        (container,) = job["spec"]["template"]["spec"]["containers"]
        env = {e["name"]: e.get("value") for e in container["env"]}

        assert container["name"] == container_name, name  # run-dma.sh sets env in this one
        assert env["DMA_FROM"] == env["DMA_TO"] == "set-by-run-dma", name
        assert "$(DMA_FROM)" in container["args"], name
        assert "$(DMA_TO)" in container["args"], name
        assert not [a for a in container["args"] if a[:2] == "20"], name  # no literal day
        assert job["spec"]["ttlSecondsAfterFinished"] > 0, name


def test_the_dma_cleaning_executors_get_1g_memory_overhead():
    """An executor was OOMKilled on 2026-10-05 with the default 384 MiB overhead."""
    (spec,) = _pod_specs(SCHOOL / "one-off" / "job-clean-dma.yaml")
    args = spec["containers"][0]["args"]
    confs = dict(args[i + 1].split("=", 1) for i, a in enumerate(args[:-1]) if a == "--conf")

    assert confs["spark.executor.memory"] == "1g"
    assert confs["spark.executor.memoryOverhead"] == "1g"


def test_the_week_count_runs_in_local_mode_from_a_configmap():
    (spec,) = _pod_specs(SCHOOL / "one-off" / "job-week-count.yaml")
    (container,) = spec["containers"]
    args = container["args"]
    volumes = {v["name"]: v for v in spec["volumes"]}
    (mount,) = [m for m in container["volumeMounts"] if m["mountPath"] == "/opt/week-count"]

    assert args[args.index("--master") + 1].startswith("local")
    assert "/opt/week-count/week_count.py" in args
    assert volumes[mount["name"]]["configMap"]["name"] == "week-count-script"
    assert spec["automountServiceAccountToken"] is False


def test_the_cassandra_load_driver_gets_no_service_variables():
    """3 Dec 2026: the `cassandra` Service put CASSANDRA_PORT=tcp://<ip>:9042 into the driver pod,
    and load_cassandra.py, which reads that name as a number, failed on its first line. As in the
    API Deployment: no service links, and the port set explicitly."""
    one_off = SCHOOL / "one-off"
    spec = yaml.safe_load((one_off / "job-load-cassandra.yaml").read_text())["spec"]["template"][
        "spec"
    ]
    container = spec["containers"][0]
    args = container["args"]
    confs = dict(arg.split("=", 1) for flag, arg in pairwise(args) if flag == "--conf")

    assert spec["enableServiceLinks"] is False  # the spark-submit pod
    assert confs["spark.kubernetes.driverEnv.CASSANDRA_PORT"] == "9042"

    # The driver is created by Spark: its pod template is mounted from a ConfigMap that is
    # applied together with the Job (`-l one-off=load-cassandra`).
    folder, name = confs["spark.kubernetes.driver.podTemplateFile"].rsplit("/", 1)
    volume_name = {m["mountPath"]: m["name"] for m in container["volumeMounts"]}[folder]
    configmap = {v["name"]: v for v in spec["volumes"]}[volume_name]["configMap"]["name"]
    kustomization = yaml.safe_load((one_off / "kustomization.yaml").read_text())
    generator = {g["name"]: g for g in kustomization["configMapGenerator"]}[configmap]
    assert generator["files"] == [name]
    assert generator["options"]["labels"] == {"one-off": "load-cassandra"}

    template = yaml.safe_load((one_off / name).read_text())
    assert template["kind"] == "Pod"
    assert template["spec"] == {"enableServiceLinks": False}


def test_the_history_download_runs_both_scripts_from_a_configmap_with_spark_in_local_mode():
    """#84: load, clean and delete per day in one pod; no executor pods, no emptyDir (#22)."""
    (spec,) = _pod_specs(SCHOOL / "one-off" / "job-dma-history.yaml")
    (container,) = spec["containers"]
    env = {e["name"]: e.get("value") for e in container["env"]}
    volumes = {v["name"]: v for v in spec["volumes"]}
    (mount,) = [m for m in container["volumeMounts"] if m["mountPath"] == "/opt/dma-history"]

    assert container["command"][-1] == "/opt/dma-history/dma_history.py"
    assert volumes[mount["name"]]["configMap"]["name"] == "dma-history-script"
    assert env["SPARK_MASTER"].startswith("local[")
    assert not [v for v in spec["volumes"] if "emptyDir" in v]
    assert spec["automountServiceAccountToken"] is False
    limits = container["resources"]["limits"]
    assert container["resources"]["requests"]["memory"] == limits["memory"]  # no OOM surprise


def _args_and_confs(name: str) -> tuple[list[str], dict[str, str]]:
    (spec,) = _pod_specs(SCHOOL / "one-off" / name)
    args = spec["containers"][0]["args"]
    confs = dict(args[i + 1].split("=", 1) for i, a in enumerate(args[:-1]) if a == "--conf")
    return args, confs


def _after(args: list[str], flag: str) -> str:
    return args[args.index(flag) + 1]


def test_the_eta_chain_writes_only_new_folders():
    """#77: the history box, the ETA table and the model go to folders nothing else uses, so the
    existing source=dma_history, eta_training* tables and /models/eta, /models/history stay."""
    clean, _ = _args_and_confs("job-clean-dma-history.yaml")
    data, _ = _args_and_confs("job-eta-data.yaml")
    train, _ = _args_and_confs("job-train-eta.yaml")

    assert (_after(clean, "--box"), _after(clean, "--source")) == ("history", "dma_history_main")
    # #96: every day from one source; Aug-Nov as the table of the committed results (the rebuilt
    # history box, the port box's visits), never the old Aug-Nov extract in source=dma_history
    ranges = [a for i, a in enumerate(data[1:]) if data[i] == "--source-range"]
    visit_ranges = [a for i, a in enumerate(data[1:]) if data[i] == "--visits-source-range"]
    assert ranges == ["dma_history:2025-12-01:2026-07-31", "dma_history_main:2026-08-01:2026-11-27"]
    assert visit_ranges == ["dma_history:2025-12-01:2026-07-31", "dma:2026-08-01:2026-11-27"]
    assert "--source" not in data and "--visits-source" not in data
    table = "$(HDFS_URI)/lake/curated/eta_training_history_main"
    assert _after(data, "--output") == table
    assert _after(train, "--input") == table
    assert _after(train, "--model-root") == "$(HDFS_URI)/models/eta-vedat"
    # the check on the original table only reads it, and saves its model apart
    check, _ = _args_and_confs("job-eta-check.yaml")
    assert _after(check, "--input") == "$(HDFS_URI)/lake/curated/eta_training_history"
    assert _after(check, "--model-root") == "$(HDFS_URI)/models/eta-vedat-check"
    assert [a for a in check if a not in train] == [
        "eta-check",
        "spark.kubernetes.driver.label.spark-job=eta-check",
        "spark.kubernetes.executor.label.spark-job=eta-check",
        "$(HDFS_URI)/lake/curated/eta_training_history",
        _after(check, "--input-label"),
        "$(HDFS_URI)/models/eta-vedat-check",
    ]


def test_the_eta_training_applies_the_committed_choices_and_never_the_committed_files():
    args, confs = _args_and_confs("job-train-eta.yaml")

    assert "local:///opt/app/spark/training/evaluate_eta.py" in args
    assert _after(args, "local:///opt/app/spark/training/evaluate_eta.py") == "test"
    assert _after(args, "--py-files") == (
        "local:///opt/app/spark/dist/common.zip,local:///opt/app/spark/dist/training.zip"
    )
    assert _after(args, "--selection") == "/opt/app/docs/eta/results/selection.json"
    assert "--other-input" in args  # a rebuilt table: the check, not the committed scoring
    assert _after(args, "--out-dir").startswith("/spark-local/")
    assert "--rerun" not in args
    assert confs["spark.kubernetes.driverEnv.SPARK_IMAGE"] == "$(SPARK_IMAGE)"  # in the metadata


def test_the_image_carries_the_selection_the_training_code_and_its_commit():
    dockerfile = (K8S.parents[1] / "spark" / "Dockerfile").read_text()
    dockerignore = (K8S.parents[1] / ".dockerignore").read_text().splitlines()

    assert "COPY docs/eta/results/selection.json /opt/app/docs/eta/results/selection.json" in (
        dockerfile
    )
    assert "dist/training.zip training" in dockerfile
    assert "GIT_SHA=${GIT_SHA}" in dockerfile
    # docs/ stays out of the build context, except that one file
    assert dockerignore.index("!docs/eta/results/selection.json") > dockerignore.index("docs")


def test_the_scorer_loads_the_named_model_and_writes_only_to_cassandra():
    """#78: #77's model by its folder, the training code in training.zip, and Cassandra reached
    the way load-cassandra reaches it (no service variables, the port set explicitly)."""
    args, confs = _args_and_confs("job-score-eta.yaml")
    (spec,) = _pod_specs(SCHOOL / "one-off" / "job-score-eta.yaml")

    assert _after(args, "--py-files") == (
        "local:///opt/app/spark/dist/common.zip,local:///opt/app/spark/dist/training.zip"
    )
    assert _after(args, "local:///opt/app/spark/jobs/score_eta.py") == "--model"
    assert _after(args, "--model") == "$(HDFS_URI)/models/eta-vedat/v=20261212T045908Z"
    assert "--dry-run" not in args
    assert spec["enableServiceLinks"] is False
    assert confs["spark.kubernetes.driverEnv.CASSANDRA_PORT"] == "9042"
    assert confs["spark.kubernetes.driverEnv.SPARK_IMAGE"] == "$(SPARK_IMAGE)"  # in the run row
    assert not [a for a in args if "/lake/" in a or "--output" in a]


def test_the_eta_tables_come_from_a_schema_job_and_configmap_of_their_own():
    """#78: the same cassandra/schema.cql as cassandra-init, under new names, by one label."""
    folder = SCHOOL / "one-off" / "eta-schema"
    kustomization = yaml.safe_load((folder / "kustomization.yaml").read_text())
    job = yaml.safe_load((folder / "job.yaml").read_text())
    one_off = yaml.safe_load((SCHOOL / "one-off" / "kustomization.yaml").read_text())

    assert "eta-schema" in one_off["resources"]
    assert kustomization["namePrefix"] == "eta-"  # never cassandra-init or cassandra-schema
    assert kustomization["labels"] == [{"pairs": {"one-off": "eta-schema"}}]
    cassandra = (folder / kustomization["resources"][0]).resolve()
    assert cassandra == K8S.parents[1] / "cassandra"
    generator = yaml.safe_load((cassandra / "kustomization.yaml").read_text())["configMapGenerator"]
    assert generator == [{"name": "cassandra-schema", "files": ["schema.cql"]}]
    spec = job["spec"]["template"]["spec"]
    assert {v["name"]: v["configMap"]["name"] for v in spec["volumes"]} == {
        "schema": "cassandra-schema"  # renamed with the prefix, to the generated ConfigMap
    }
    (container,) = spec["containers"]
    assert "cqlsh cassandra 9042 -f /cql/schema.cql" in container["command"][-1]


def test_the_scorer_and_the_schema_job_are_run_by_run_dma():
    script = (SCHOOL / "run-dma.sh").read_text()

    assert (
        "train-eta eta-check score-eta eta-monthly)" in script
    )  # SPARK_JOBS: waited for, cleaned up
    assert "load-cassandra | train-eta | eta-check | score-eta)" in script
    assert "  eta-schema)\n    [[ $# -eq 1 ]] || usage\n    run_schema" in script


# ------------------------------------------------------------------ the scheduled scorer
CRON = SCHOOL / "scheduled" / "cronjob-score-eta.yaml"


def test_the_scheduled_scorer_ships_suspended_and_never_overlaps():
    """Every 15 minutes in UTC, suspended until resumed; one run at a time, and a few kept."""
    cron = yaml.safe_load(CRON.read_text())
    spec = cron["spec"]
    job = spec["jobTemplate"]["spec"]

    assert cron["kind"] == "CronJob"
    assert (spec["schedule"], spec["timeZone"]) == ("*/15 * * * *", "Etc/UTC")
    assert spec["suspend"] is True
    assert spec["concurrencyPolicy"] == "Forbid"
    assert (spec["successfulJobsHistoryLimit"], spec["failedJobsHistoryLimit"]) == (3, 3)
    assert 0 < spec["startingDeadlineSeconds"] <= 15 * 60  # a missed run is skipped, not late
    assert job["backoffLimit"] == 0
    assert job["activeDeadlineSeconds"] < 15 * 60  # done or stopped before the next one is due
    assert "ttlSecondsAfterFinished" not in job  # the history limits decide what stays


def test_the_scheduled_scorer_runs_spark_in_its_own_pod_and_leaves_nothing_behind():
    """Local mode: no driver or executor pods, claims or ConfigMaps per run (#67), no API token."""
    (spec,) = _pod_specs(CRON)
    (container,) = spec["containers"]
    args = container["args"]
    env = {e["name"]: e for e in container["env"]}

    assert container["command"] == ["/opt/spark/bin/spark-submit"]
    assert (_after(args, "--master"), _after(args, "--deploy-mode")) == ("local[2]", "client")
    assert _after(args, "--py-files") == (
        "/opt/app/spark/dist/common.zip,/opt/app/spark/dist/training.zip"
    )
    assert _after(args, "/opt/app/spark/jobs/score_eta.py") == "--model"
    assert not [a for a in args if a.startswith("spark.kubernetes")]
    assert spec["automountServiceAccountToken"] is False
    assert "serviceAccountName" not in spec
    assert spec["enableServiceLinks"] is False
    assert env["CASSANDRA_PORT"]["value"] == "9042"
    assert env["CASSANDRA_CONTACT_POINTS"]["value"] == "cassandra"
    assert env["HDFS_URI"]["valueFrom"]["configMapKeyRef"]["name"] == "spark-school-env"
    assert "--dry-run" not in args and not [a for a in args if "--output" in a]


def test_the_scheduled_and_the_one_off_scorer_use_the_same_model():
    one_off, _ = _args_and_confs("job-score-eta.yaml")
    (spec,) = _pod_specs(CRON)

    assert _after(spec["containers"][0]["args"], "--model") == _after(one_off, "--model")


def test_the_cronjob_is_applied_on_its_own_with_the_shared_image():
    school = yaml.safe_load((SCHOOL / "kustomization.yaml").read_text())
    scheduled = yaml.safe_load((SCHOOL / "scheduled" / "kustomization.yaml").read_text())
    (replacement,) = scheduled["replacements"]

    assert not [r for r in school["resources"] if "scheduled" in r or "cronjob" in r]
    assert scheduled["resources"] == ["cronjob-score-eta.yaml"]
    assert scheduled["components"] == ["../image"]
    assert replacement["source"]["fieldPath"].endswith("containers.[name=score].image")
    (target,) = replacement["targets"]
    assert target["fieldPaths"] == [
        "spec.jobTemplate.spec.template.spec.containers.[name=score].env.[name=SPARK_IMAGE].value"
    ]


def test_make_runs_the_cronjob_script_which_checks_the_disk_before_it_starts_anything():
    makefile = (K8S.parents[1] / "Makefile").read_text()
    script = (SCHOOL / "scheduled" / "score-eta-cron.sh").read_text()

    assert "ACTION ?= apply\n" in makefile
    assert 'infra/k8s/spark/school/scheduled/score-eta-cron.sh "$(ACTION)"' in makefile
    assert 'MIN_FREE_GIB="${MIN_FREE_GIB:-2}"' in script  # the runbook's gate for Spark Jobs
    assert '-l "$SELECTOR"' in script and "SELECTOR=scheduled=score-eta" in script
    apply = script[script.index("  apply)") : script.index("  resume)")]
    resume = script[script.index("  resume)") : script.index("  suspend)")]
    suspend = script[script.index("  suspend)") : script.index("  status)")]
    assert apply.index("check_disk") < apply.index("kubectl")
    assert resume.index("check_disk") < resume.index("check_tables") < resume.index("set_suspend")
    assert "set_suspend true" in suspend and "check_disk" not in suspend


# ------------------------------------------------------------------ the full-year retrain
def test_the_monthly_stage_job_reads_the_year_table_and_saves_to_a_folder_of_its_own():
    """The monthly backtest (#117) in cluster mode: the eta-data table, a new model folder (the
    live scorer keeps #77's model until it is switched), its report on the driver's scratch."""
    args, confs = _args_and_confs("job-eta-monthly.yaml")
    data, _ = _args_and_confs("job-eta-data.yaml")
    (job,) = [
        d
        for d in yaml.safe_load_all((SCHOOL / "one-off" / "job-eta-monthly.yaml").read_text())
        if d
    ]

    assert _after(args, "--py-files") == (
        "local:///opt/app/spark/dist/common.zip,local:///opt/app/spark/dist/training.zip"
    )
    assert _after(args, "local:///opt/app/spark/training/evaluate_eta.py") == "monthly"
    assert _after(args, "--input") == _after(data, "--output")
    assert _after(args, "--model-root") == "$(HDFS_URI)/models/eta-year"
    assert _after(args, "--out-dir").startswith(SCRATCH + "/")
    assert "--rerun" not in args
    assert confs["spark.kubernetes.driver.label.spark-job"] == "eta-monthly"
    assert confs["spark.kubernetes.executor.label.spark-job"] == "eta-monthly"
    assert confs["spark.kubernetes.driverEnv.SPARK_IMAGE"] == "$(SPARK_IMAGE)"  # build info
    for key in ("spark.driver.memory", "spark.executor.memory", "spark.executor.instances"):
        assert key in confs
    assert job["metadata"]["labels"] == {"one-off": "eta-monthly"}
    assert job["spec"]["backoffLimit"] == 0
    assert job["spec"]["activeDeadlineSeconds"] >= 6 * 3600  # about 80 fits on the year


def test_run_dma_checks_the_disk_and_the_image_before_the_monthly_job_starts():
    script = (SCHOOL / "run-dma.sh").read_text()
    makefile = (K8S.parents[1] / "Makefile").read_text()

    assert "eta-check score-eta eta-monthly)" in script  # SPARK_JOBS: waited for, cleaned up
    case = script[script.index("  eta-monthly)\n") :]
    case = case[: case.index(";;")]
    assert case.index("check_disk") < case.index("check_image_has") < case.index("run_whole")
    assert 'MIN_FREE_GIB="${MIN_FREE_GIB:-2}"' in script  # the runbook's gate for Spark Jobs
    assert "infra/k8s/spark/school/run-dma.sh eta-monthly" in makefile


def test_the_monthly_stage_commit_is_on_main():
    """run-dma.sh refuses an image built before this commit: it has no monthly stage."""
    import subprocess

    script = (SCHOOL / "run-dma.sh").read_text()
    commit = script.split("MONTHLY_STAGE_COMMIT=")[1].split()[0]
    repo = K8S.parents[1]
    log = subprocess.run(
        ["git", "-C", str(repo), "log", "-1", "--format=%s", commit],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    assert "monthly backtest" in log
