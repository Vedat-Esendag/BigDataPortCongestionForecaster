"""Cold-start gates (#71), without a running cluster."""

import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml

K8S = Path(__file__).resolve().parents[2] / "infra" / "k8s"


def test_recorder_gate_targets_all_four_drivers():
    school = K8S / "spark" / "school"
    config = yaml.safe_load((school / "kustomization.yaml").read_text())
    gate = next(p for p in config["patches"] if p["path"] == "wait-for-hdfs.yaml")
    key, value = gate["target"]["labelSelector"].split("=")
    drivers = [
        obj
        for resource in config["resources"]
        for obj in yaml.safe_load_all((school / resource).read_text())
        if obj["kind"] == gate["target"]["kind"] == "StatefulSet"
    ]
    assert len(drivers) == 4
    assert all(driver["metadata"]["labels"][key] == value for driver in drivers)
    (operation,) = yaml.safe_load((school / gate["path"]).read_text())
    assert operation["path"] == "/spec/template/spec/initContainers"
    (wait,) = operation["value"]
    assert wait["envFrom"] == [{"configMapRef": {"name": "hdfs-config"}}]
    script = wait["args"][-1]
    assert "hdfs dfsadmin -safemode get" in script
    assert "Safe mode is OFF" in script


def _registry_check():
    manifest = yaml.safe_load((K8S / "apps/ais-producer/deployment.yaml").read_text())
    pod = manifest["spec"]["template"]["spec"]
    (wait,) = pod["initContainers"]
    (producer,) = pod["containers"]
    assert wait["image"] == producer["image"]
    (url,) = wait["env"]
    assert url in producer["env"]
    return wait["args"][0], url["value"]


def test_registry_retries_until_http_200():
    script, url = _registry_check()
    busy, ready = MagicMock(), MagicMock()
    busy.__enter__.return_value.status = 503
    ready.__enter__.return_value.status = 200
    with (
        patch.dict(os.environ, SCHEMA_REGISTRY_URL=url),
        patch("urllib.request.urlopen", side_effect=[ConnectionRefusedError(), busy, ready]) as get,
        patch("time.sleep") as sleep,
    ):
        exec(script, {})
        get.assert_called_with(url + "/subjects", timeout=5)
        assert get.call_count == 3
        assert sleep.call_count == 2


def test_registry_gives_up_if_unavailable():
    script, url = _registry_check()
    with (
        patch.dict(os.environ, SCHEMA_REGISTRY_URL=url),
        patch("urllib.request.urlopen", side_effect=TimeoutError) as get,
        patch("time.sleep"),
        patch("builtins.print"),
    ):
        try:
            exec(script, {})
        except SystemExit as error:
            assert error.code
            assert get.call_count == 60
        else:
            raise AssertionError("Producer started without Schema Registry")
