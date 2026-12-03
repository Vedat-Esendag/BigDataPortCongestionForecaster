"""make k8s-health: infra/k8s/health.sh only reads, and scripts/k8s_health.py gives the verdicts."""

from __future__ import annotations

import ast
import io
import json
import re
from pathlib import Path

import k8s_health
import pytest
import yaml
from k8s_health import FAIL, OK, WARN

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "infra" / "k8s" / "health.sh"
MODULE = REPO / "scripts" / "k8s_health.py"
SCHOOL = REPO / "infra" / "k8s" / "spark" / "school"

# --- Read-only ----------------------------------------------------------------------------------

READ_ONLY_KUBECTL = {"get", "exec", "logs", "describe", "top", "port-forward"}
MUTATING_KUBECTL = {
    *("apply", "create", "delete", "patch", "scale", "rollout", "edit", "label", "annotate"),
    *("cp", "replace", "set", "run", "expose", "autoscale", "drain", "cordon", "uncordon"),
    *("taint", "debug"),
}
HDFS_WRITES = {
    *("-put", "-rm", "-rmr", "-rmdir", "-mkdir", "-mv", "-cp", "-copyFromLocal", "-touchz"),
    *("-moveFromLocal", "-touch", "-chmod", "-chown", "-chgrp", "-setrep", "-appendToFile"),
    *("-truncate", "-concat", "-expunge", "-createSnapshot", "-deleteSnapshot", "-setfacl"),
    *("-renameSnapshot", "-setfattr"),
}
# Anything else that writes: Spark jobs, Kafka topic or offset changes, HTTP other than GET.
OTHER_WRITES = {
    *("spark-submit", "kafka-console-producer", "kafka-topics", "kafka-configs", "--create"),
    *("--reset-offsets", "--delete", "--alter", "--execute", "POST", "PUT", "DELETE", "PATCH"),
    "-X",
}


def code_lines(text: str) -> list[str]:
    """The script's commands: comment lines dropped, continued lines joined."""
    text = re.sub(r"\\\n\s*", " ", text)
    return [line for line in text.splitlines() if not line.lstrip().startswith("#")]


def writes_in(text: str) -> list[str]:
    """Every command in a shell script that could change something, as 'what: line'."""
    found = []
    for line in code_lines(text):
        tokens = re.findall(r"[^\s'\"()]+", line)
        for i, token in enumerate(tokens):
            if token == "kubectl":
                verb = next((t for t in tokens[i + 1 :] if not t.startswith("-")), "")
                if verb in MUTATING_KUBECTL or verb not in READ_ONLY_KUBECTL:
                    found.append(f"kubectl {verb}: {line.strip()}")
        found += [
            f"{token}: {line.strip()}"
            for token in tokens
            if token in HDFS_WRITES | OTHER_WRITES or token.startswith(("method=", "data="))
        ]
    return found


@pytest.mark.parametrize(
    "line",
    [
        "kubectl delete pod kafka-0",
        "kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school",
        "kubectl scale statefulset kafka --replicas=0",
        "kubectl cp file kafka-0:/tmp/file",
        "kubectl exec hdfs-namenode-0 -- hdfs dfs -rm -r /lake/raw",
        "kubectl exec hdfs-namenode-0 -- \\\n  hdfs dfs -put local /lake/raw",
        "kubectl exec kafka-0 -- kafka-topics --bootstrap-server x --delete --topic t",
        "kubectl exec deploy/kafka-connect -- curl -X PUT http://localhost:8083/connectors/x",
        'urllib.request.urlopen(request, data=b"{}")',
    ],
)
def test_the_read_only_check_catches_a_write(line):
    assert writes_in(line)


def test_health_sh_runs_no_command_that_writes():
    script = SCRIPT.read_text()
    kubectl_verbs = {
        tokens[tokens.index("kubectl") + 1]
        for line in code_lines(script)
        if "kubectl" in (tokens := line.split())
    }

    assert writes_in(script) == []
    assert kubectl_verbs == {"exec", "get"}
    # The HDFS commands it runs: stat, count and cat, nothing else.
    assert set(re.findall(r"hdfs dfs (-\w+)", script)) == {"-stat", "-count", "-cat"}


def test_k8s_health_py_starts_no_process_and_opens_no_connection():
    tree = ast.parse(MODULE.read_text())
    imported = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import | ast.ImportFrom)
        for alias in (node.names if isinstance(node, ast.Import) else [ast.alias(node.module)])
    }
    names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}

    assert imported <= {"__future__", "calendar", "dataclasses", "json", "re", "sys", "time"}
    assert not names & {"open", "exec", "eval", "__import__"}


def test_no_em_dashes():
    for path in (SCRIPT, MODULE, Path(__file__)):
        assert chr(0x2014) not in path.read_text(), path.name


# --- Wiring -------------------------------------------------------------------------------------


def test_make_k8s_health_runs_the_script_with_gap():
    makefile = (REPO / "Makefile").read_text()
    phony = re.search(r"^\.PHONY:((?:.*\\\n)*.*)$", makefile, re.MULTILINE)[1]
    rule = re.search(r"^k8s-health: ## (.+)\n\t(.+)$", makefile, re.MULTILINE)

    assert makefile.startswith("# Port Analysis Tool.")
    assert "k8s-health" in phony.split()
    assert "read-only" in rule[1].lower()
    assert rule[2] == 'GAP="$(GAP)" infra/k8s/health.sh'


def recorder_args() -> dict[str, list[str]]:
    args = {}
    for path in sorted(SCHOOL.glob("recorder-*.yaml")):
        for doc in yaml.safe_load_all(path.read_text()):
            if doc and doc["kind"] == "StatefulSet":
                (container,) = doc["spec"]["template"]["spec"]["containers"]
                args[path.name] = container["args"]
    return args


def test_the_health_check_reads_the_topics_of_the_four_recorders():
    recorder_topics = {args[args.index("--topic") + 1] for args in recorder_args().values()}
    script_topics = re.search(r"^topics=\(([^)]*)\)$", SCRIPT.read_text(), re.MULTILINE)[1]

    assert len(recorder_topics) == 4
    assert set(k8s_health.TOPICS) == set(script_topics.split()) == recorder_topics


def test_the_batch_age_limits_follow_the_recorders_trigger():
    """The limits are counted in triggers: they assume the 1-minute default nobody overrides."""
    source = (REPO / "spark" / "streaming" / "kafka_to_lake.py").read_text()

    assert re.search(r'"--trigger",\s*default="1 minute"', source)
    assert not [name for name, args in recorder_args().items() if "--trigger" in args]
    assert k8s_health.TRIGGER_SECONDS == 60


# --- Verdicts -----------------------------------------------------------------------------------

T1 = 1796326800  # 2026-12-03 19:40:00Z
TODAY_MS = 1796256000000  # 2026-12-03 00:00Z
DAY_MS = 86_400_000


def producer(position: int, static: int, last: float) -> str:
    return "\n".join(
        [
            "# HELP ais_messages_produced_total Messages delivered to Kafka",
            f'ais_messages_produced_total{{topic="ais.position"}} {position}.0',
            f'ais_messages_produced_total{{topic="ais.static"}} {static}.0',
            "ais_websocket_connected 1.0",
            f"ais_last_message_timestamp_seconds {last}",
        ]
    )


def offsets(position: int, static: int, forecast: int, observation: int) -> str:
    lines = [f"ais.position:{p}:{position}" for p in range(3)]
    lines += [f"ais.static:{p}:{static}" for p in range(3)]
    lines += [f"weather.forecast:0:{forecast}", f"weather.observation:0:{observation}"]
    return "\n".join(lines)


def commits(now: float, ages: dict[str, float]) -> str:
    lines = []
    for topic in k8s_health.TOPICS:
        lines.append(f"directory|{topic}|1795445217276")
        newest = now - ages.get(topic, 20)
        lines += [f"regular file|{100 + i}|{int((newest - 60 * (2 - i)) * 1000)}" for i in range(3)]
    return "\n".join(lines)


CONNECT = json.dumps(
    {
        "open-meteo-wind-dkebj": {
            "state": "RUNNING",
            "tasks": ["RUNNING"],
            "topic": "weather.forecast",
            "period_ms": "3600000",
        },
        "dmi-wind-dkebj-06080": {
            "state": "RUNNING",
            "tasks": ["RUNNING"],
            "topic": "weather.observation",
            "period_ms": "600000",
        },
    }
)
FILES = """\
           1           36             165432 /lake/raw/ais_position/day=2026-12-02
           1         3196           14636530 /lake/raw/ais_position/day=2026-12-03
           1         1627            7862474 /lake/raw/ais_static/day=2026-12-03
           1           20             125242 /lake/raw/weather_forecast/day=2026-12-03
           1          117            1115594 /lake/raw/weather_observation/day=2026-12-03"""
CHECKPOINT = (
    '{"ais.position":{"2":200,"1":200,"0":200}}v1\n{"ais.static":{"0":50,"1":50,"2":50}}'
    '{"weather.forecast":{"0":158}}{"weather.observation":{"0":470}}'
)
PODS = (
    "ais-producer-1\tRunning\t\tais-producer,true,0,,,;\n"
    "kafka-0\tRunning\t\tkafka,true,0,,,;\n"
    "hdfs-init-1\tSucceeded\t\thdfs-init,false,0,,,;\n"
)
# The ais.position offset of each partition at 00:00Z of 30 Nov, 1, 2 and 3 Dec.
DAY_STARTS = "\n".join(
    f"T {TODAY_MS - back * DAY_MS}\n" + "\n".join(f"ais.position:{p}:{n}" for p in range(3))
    for back, n in ((3, 100), (2, 120), (1, 150), (0, 180))
)


def healthy(gap: int = 60) -> dict[tuple[int, str], tuple[int, str]]:
    t2 = T1 + gap
    return {
        (0, "meta"): (0, f"gap={gap}\ntoday_ms={TODAY_MS}"),
        (0, "daystarts"): (0, DAY_STARTS),
        (1, "time"): (0, str(T1)),
        (2, "time"): (0, str(t2)),
        (1, "producer"): (0, producer(100, 50, T1 - 2)),
        (2, "producer"): (0, producer(110, 51, t2 - 1)),
        (1, "offsets"): (0, offsets(198, 50, 158, 470)),
        (2, "offsets"): (0, offsets(200, 51, 158, 470)),
        (1, "connect"): (0, CONNECT),
        (2, "connect"): (0, CONNECT),
        (1, "commits"): (0, commits(T1, {})),
        (2, "commits"): (0, commits(t2, {})),
        (1, "files"): (0, FILES),
        (2, "files"): (0, FILES),
        (1, "checkpoint"): (0, CHECKPOINT),
        (2, "checkpoint"): (0, CHECKPOINT),
        (1, "pods"): (0, PODS),
        (2, "pods"): (0, PODS),
    }


def stream(sections: dict[tuple[int, str], tuple[int, str]]) -> str:
    return "".join(f"@@ {r} {name} {rc}\n{text}\n" for (r, name), (rc, text) in sections.items())


def verdicts(sections) -> dict[str, k8s_health.Row]:
    rows, _ = k8s_health.evaluate(k8s_health.parse_sections(stream(sections)))
    return {row.check: row for row in rows}


def test_a_healthy_cluster_is_all_ok_and_exits_0(monkeypatch, capsys):
    rows = verdicts(healthy())
    monkeypatch.setattr("sys.stdin", io.StringIO(stream(healthy())))

    assert {row.verdict for row in rows.values()} == {OK}
    assert k8s_health.main() == 0
    assert "| OK      |" in capsys.readouterr().out


def test_a_producer_that_sent_nothing_fails_and_the_exit_code_is_1(monkeypatch):
    sections = healthy()
    sections[(2, "producer")] = (0, producer(100, 50, T1 - 2))
    monkeypatch.setattr("sys.stdin", io.StringIO(stream(sections)))

    assert verdicts(sections)["producer: messages sent to Kafka"].verdict == FAIL
    assert k8s_health.main() == 1


def test_a_producer_restart_between_the_rounds_is_a_warning():
    sections = healthy()
    sections[(2, "producer")] = (0, producer(3, 1, T1 + 59))

    assert verdicts(sections)["producer: messages sent to Kafka"].verdict == WARN


def test_kafka_topics_are_judged_by_their_own_cadence():
    sections = healthy(gap=60)
    sections[(2, "offsets")] = (0, offsets(198, 50, 158, 470))
    rows = verdicts(sections)

    assert rows["kafka end offset: ais.position"].verdict == FAIL  # positions come every minute
    assert rows["kafka end offset: ais.static"].verdict == WARN  # quiet minutes happen
    assert rows["kafka end offset: weather.forecast"].verdict == OK  # one poll an hour
    assert rows["kafka end offset: weather.observation"].verdict == OK  # one poll in 10 min


def test_a_weather_topic_unchanged_for_longer_than_its_poll_period_fails():
    sections = healthy(gap=700)

    assert verdicts(sections)["kafka end offset: weather.observation"].verdict == FAIL
    assert verdicts(sections)["kafka end offset: weather.forecast"].verdict == OK


def test_a_connector_with_a_failed_task_fails():
    broken = json.loads(CONNECT)
    broken["dmi-wind-dkebj-06080"]["tasks"] = ["FAILED"]
    sections = healthy()
    sections[(2, "connect")] = (0, json.dumps(broken))

    assert verdicts(sections)["connector: dmi-wind-dkebj-06080"].verdict == FAIL
    assert verdicts(sections)["connector: open-meteo-wind-dkebj"].verdict == OK


@pytest.mark.parametrize(
    ("topic", "age", "verdict"),
    [
        ("ais.position", 4 * 60, OK),
        ("ais.position", 7 * 60, WARN),
        ("ais.position", 11 * 60, FAIL),
        ("ais.static", 9 * 60, OK),
        ("weather.forecast", 50 * 60, OK),
        ("weather.forecast", 70 * 60, WARN),
        ("weather.observation", 31 * 60, FAIL),
    ],
)
def test_recorder_verdicts_follow_the_age_of_the_newest_batch(topic, age, verdict):
    sections = healthy()
    sections[(2, "commits")] = (0, commits(T1 + 60, {topic: age}))
    dataset = topic.replace(".", "_")

    assert verdicts(sections)[f"recorder: {dataset} newest batch"].verdict == verdict


def test_a_recorder_missing_from_the_checkpoint_listing_fails():
    sections = healthy()
    text = commits(T1 + 60, {})
    sections[(2, "commits")] = (1, text.split("directory|weather.observation")[0] + "No such file")

    row = verdicts(sections)["recorder: weather_observation newest batch"]
    assert row.verdict == FAIL
    assert "No such file" in row.note
    assert verdicts(sections)["recorder: ais_position newest batch"].verdict == OK


def test_the_recorder_line_shows_todays_files_and_what_it_has_not_committed():
    note = verdicts(healthy())["recorder: ais_position newest batch"].note

    assert "today's files 3196 -> 3196" in note
    assert "Kafka holds 0 messages not committed yet" in note


@pytest.mark.parametrize(
    ("pod", "verdict"),
    [
        ("kafka-0\tRunning\t\tkafka,true,1,2026-12-03T17:40:00Z,OOMKilled,;", WARN),  # 2 h ago
        ("kafka-0\tRunning\t\tkafka,true,1,2026-12-02T12:00:00Z,Error,;", OK),  # 31 h ago
        ("kafka-0\tRunning\t\tkafka,false,5,2026-12-03T19:39:00Z,Error,CrashLoopBackOff;", FAIL),
        ("kafka-0\tPending\t\t", FAIL),
    ],
)
def test_pod_verdicts(pod, verdict):
    sections = healthy()
    for round_ in (1, 2):
        sections[(round_, "pods")] = (0, PODS.replace("kafka-0\tRunning\t\tkafka,true,0,,,;", pod))

    row = verdicts(sections)["pod: kafka-0"]
    assert row.verdict == verdict
    if verdict == WARN:
        assert "restarted 2.0 h ago (kafka: OOMKilled)" in row.note


def test_completed_job_pods_are_one_line():
    row = verdicts(healthy())["pods: completed (one-off Jobs)"]

    assert (row.round1, row.verdict, row.note) == ("1", OK, "hdfs-init-1")


def test_rows_per_day_are_kafka_messages_between_two_day_starts():
    rows = verdicts(healthy())

    assert rows["rows/day ais_position 2026-11-30"].round1 == str(3 * (120 - 100))
    assert rows["rows/day ais_position 2026-12-02"].round1 == str(3 * (180 - 150))
    assert "36 files, 2.5 rows per file" in rows["rows/day ais_position 2026-12-02"].note
    today = rows["rows/day ais_position 2026-12-03 (today)"]
    assert (today.round1, today.round2) == (str(3 * (198 - 180)), str(3 * (200 - 180)))


def test_a_partition_with_no_message_after_a_day_start_counts_up_to_its_end_offset():
    sections = healthy()
    # No message in partition 2 since 00:00Z today: its offset at that time is its end offset.
    sections[(0, "daystarts")] = (0, DAY_STARTS.replace("ais.position:2:180", ""))

    row = verdicts(sections)["rows/day ais_position 2026-12-02"]
    assert row.round1 == str((180 - 150) * 2 + (198 - 150))


def test_a_read_that_failed_is_a_fail_with_the_error():
    sections = healthy()
    sections[(2, "offsets")] = (1, "error: read tcp 10.0.0.1:1->10.0.0.2:16443: i/o timeout")

    row = verdicts(sections)["kafka end offset: ais.position"]
    assert row.verdict == FAIL
    assert "i/o timeout" in row.note


def test_ages_are_counted_from_the_time_of_each_read():
    # The round started at T1 + 60, but the checkpoint was listed 400 s later.
    text = stream(healthy()).replace("@@ 2 commits 0\n", f"@@ 2 commits 0 {T1 + 460}\n")
    rows, _ = k8s_health.evaluate(k8s_health.parse_sections(text))
    row = {row.check: row for row in rows}["recorder: ais_position newest batch"]

    assert (row.round2, row.verdict) == ("#102, 7 min old", WARN)
