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
    return [d["spec"]["template"]["spec"] for d in docs if d["kind"] in ("StatefulSet", "Job")]


def test_spark_drivers_in_their_own_pod_mount_scratch_on_the_data_disk():
    """The recorders (client mode) and lake-check (local mode) are pods Spark does not create."""
    paths = [
        SCHOOL / "recorder-ais-position.yaml",
        SCHOOL / "recorder-ais-static.yaml",
        SCHOOL / "one-off" / "job-lake-check.yaml",
        SCHOOL / "one-off" / "job-week-count.yaml",
        SCHOOL / "one-off" / "job-dma-history.yaml",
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
