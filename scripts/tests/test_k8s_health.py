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
#
# An allowlist, not a denylist: health.sh may run exactly these cluster commands (whitespace
# collapsed), and a change to any of them must change this list too.

ALLOWED_COMMANDS = sorted(
    [
        'kubectl exec deploy/ais-producer -c ais-producer -- sh -c "$in_pod" _ 30 '
        'python -B -c "$producer_metrics"',
        'kubectl exec kafka-0 -c kafka -- sh -c "$in_pod" _ 45 kafka-get-offsets '
        '--bootstrap-server localhost:9092 --topic-partitions "$topic_list" --time -1',
        'kubectl exec deploy/kafka-connect -c kafka-connect -- sh -c "$in_pod" _ 60 '
        'python3 -B -c "$connector_states"',
        'kubectl exec hdfs-namenode-0 -c namenode -- sh -c "$in_pod" _ 45 '
        "hdfs dfs -stat '%F|%n|%Y' \"${commit_paths[@]}\"",
        'kubectl exec hdfs-namenode-0 -c namenode -- sh -c "$in_pod" _ 45 '
        "hdfs dfs -count '/lake/raw/*/day=*'",
        'kubectl exec hdfs-namenode-0 -c namenode -- sh -c "$in_pod" _ 45 '
        'hdfs dfs -cat "${files[@]}"',
        'kubectl get pods --request-timeout=30s -o jsonpath="$pod_fields"',
        'kubectl exec kafka-0 -c kafka -- sh -c "$in_pod" _ 90 '
        'bash -c \'for t in "$@"; do echo "T $t" kafka-get-offsets --bootstrap-server '
        'localhost:9092 --topic-partitions ais.position --time "$t" done\' _ "${starts[@]}"',
    ]
)
IN_POD = (
    "in_pod='s=$1; shift; if command -v timeout >/dev/null 2>&1; "
    'then exec timeout "$s" "$@"; fi; exec "$@"\''
)
# Outside those commands, nothing may name a tool or a form that writes or reaches the cluster.
FORBIDDEN = re.compile(
    r"\b(curl|wget|ncat|nc|redis-cli|cqlsh|kafka-[\w-]+|hdfs|dfsadmin|safemode|spark-submit"
    r"|rm|mv|cp|dd|tee|truncate)\b"
    r"|(^|\s)-X\w*|--request|--data|(^|\s)-[dT](\s|$)|\bmethod=|\bdata="
    r"|\b(TRUNCATE|DROP|DELETE|INSERT|UPDATE|ALTER|FLUSHALL|FLUSHDB)\b"
    r"|urlopen\(\s*[^,()]+,(?!\s*timeout=)|\bRequest\("
    r"|>\s*/(?!dev/null)",
    re.MULTILINE,
)
# What the two in-pod Python snippets may call.
SNIPPET_CALLS = {"urlopen", "read", "decode", "print", "load", "quote", "get", "dumps"}
SNIPPET_IMPORTS = {"json", "urllib.request", "urllib.parse"}


def shell_code(text: str) -> str:
    """The script with comment lines dropped and backslash-newline continuations joined."""
    text = re.sub(r"\\\n\s*", " ", text)
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))


def commands(text: str, word: str = "kubectl") -> list[tuple[int, int, str]]:
    """Each command from `word` to its end (an unquoted newline, ;, | or &): (start, end, text)."""
    code, found = shell_code(text), []
    for match in re.finditer(rf"\b{word}\b", code):
        i, quote = match.start(), None
        j = i
        while j < len(code):
            c = code[j]
            if quote:
                if c == quote:
                    quote = None
                elif c == "\\" and quote == '"':
                    j += 1
            elif c in "'\"":
                quote = c
            elif c in "\n;|&":
                break
            j += 1
        found.append((i, j, " ".join(code[i:j].split())))
    return found


def problems(text: str) -> list[str]:
    """Everything in a shell script that is not on the allowlist, as 'why: what'."""
    code, out, rest = shell_code(text), [], []
    allowed, last = list(ALLOWED_COMMANDS), 0
    for i, j, command in commands(text):
        if command in allowed:
            allowed.remove(command)
        else:
            out.append(f"kubectl command not on the allowlist: {command}")
        rest.append(code[last:i])
        last = j
    rest.append(code[last:])
    rest_code = "".join(rest).replace(IN_POD, "")
    for snippet in python_snippets(text).values():
        rest_code = rest_code.replace(snippet, "")
        out += [f"in-pod Python: {why}" for why in snippet_problems(snippet)]
    out += [f"forbidden: {m.group(0).strip()}" for m in FORBIDDEN.finditer(rest_code)]
    return out


def python_snippets(text: str) -> dict[str, str]:
    return dict(re.findall(r"^(producer_metrics|connector_states)='([^']*)'", text, re.M))


def snippet_problems(snippet: str) -> list[str]:
    tree, out = ast.parse(snippet), []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module]
            out += [f"import {n}" for n in names if n not in SNIPPET_IMPORTS]
        if isinstance(node, ast.Call):
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "?")
            if name not in SNIPPET_CALLS:
                out.append(f"call {name}()")
            if name == "urlopen" and (
                len(node.args) != 1 or {k.arg for k in node.keywords} - {"timeout"}
            ):
                out.append("urlopen with data or options other than timeout")
        url = str(node.value) if isinstance(node, ast.Constant) else ""
        if url.startswith("http") and not url.startswith("http://localhost:"):
            out.append(f"URL {url}")
    return out


@pytest.mark.parametrize(
    "line",
    [
        # Lines a denylist of kubectl verbs and hdfs flags missed (cold review of #58).
        "kubectl exec deploy/kafka-connect -- curl -XPOST http://localhost:8083/connectors",
        "curl -d '{}' http://localhost:18083/connectors",
        "curl --data '{}' http://localhost:18083/connectors",
        "curl -T file http://localhost:18083/x",
        "curl --request=DELETE http://localhost:18083/connectors/x",
        'urllib.request.urlopen(url, b"")',
        'urllib.request.Request(url, b"{}")',
        "op=rm; kubectl exec hdfs-namenode-0 -- hdfs dfs -$op /lake/raw",
        "hdfs dfs -$op /lake/raw",
        "kafka-delete-records --bootstrap-server localhost:9092 --offset-json-file f",
        "kafka-console-consumer --bootstrap-server localhost:9092 --topic t --group g",
        "kafka-consumer-groups --bootstrap-server localhost:9092 --delete-offsets --group g",
        'cqlsh -e "TRUNCATE portcongestion.visits_by_port_month"',
        'cqlsh -e "DROP KEYSPACE portcongestion"',
        "redis-cli FLUSHALL",
        "k=kubectl; $k delete pod kafka-0",
        '"${KUBECTL:-kubectl}" delete pod kafka-0',
        "kubectl exec hdfs-namenode-0 -- rm -rf /tmp/x",
        'kubectl exec kafka-0 -- sh -c "echo x > /tmp/f"',
        'sh -c "echo x > /tmp/f"',
        "kubectl exec hdfs-namenode-0 -- hdfs dfsadmin -safemode enter",
        "kubectl exec hdfs-namenode-0 -- hdfs dfs -get /lake/raw /tmp",
        # And the plain ones.
        "kubectl delete pod kafka-0",
        "kubectl -n bd-gr-05 apply -k infra/k8s/overlays/school",
        "kubectl scale statefulset kafka --replicas=0",
        "kubectl exec hdfs-namenode-0 -- \\\n  hdfs dfs -put local /lake/raw",
        "kubectl exec kafka-0 -- kafka-topics --bootstrap-server x --delete --topic t",
    ],
)
def test_the_read_only_check_catches_a_write(line):
    assert problems(line)


def test_a_bad_in_pod_python_snippet_is_caught():
    script = (
        "producer_metrics='import urllib.request\n"
        'urllib.request.urlopen("http://localhost:9100/x", b"{}")\''
    )
    assert problems(script)


def test_health_sh_runs_exactly_the_allowed_commands():
    script = SCRIPT.read_text()

    assert sorted(command for _, _, command in commands(script)) == ALLOWED_COMMANDS
    assert IN_POD in script.splitlines()
    assert set(python_snippets(script)) == {"producer_metrics", "connector_states"}
    assert problems(script) == []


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
        "open-meteo-marine-dkebj": {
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
RUNNING_PODS = [
    "ais-producer-64b64d77f6-f2h76",
    "kafka-0",
    "schema-registry-79b556b667-txvxj",
    "kafka-connect-574c8c5775-7xjjg",
    "hdfs-namenode-0",
    "hdfs-datanode-0",
    *(
        name
        for topic, hash_ in (
            ("ais-position", "8939d9a22c997810"),
            ("ais-static", "e988bba22c99795d"),
            ("weather-forecast", "9f5b65a22ca5af6c"),
            ("weather-observation", "9947c8a22ca5adfa"),
        )
        for name in (f"kafka-to-lake-{topic}-0", f"kafka-to-lake-{topic}-{hash_}-exec-1")
    ),
    "cassandra-0",
    "api-7bdfd9f989-bsmc4",
    "api-7bdfd9f989-qg6lk",
    "dashboard-7b9774889b-xcfbg",
]
PODS = (
    "".join(f"{name}\tRunning\t\tc,true,0,,,;\n" for name in RUNNING_PODS if name != "kafka-0")
    + "kafka-0\tRunning\t\tkafka,true,0,,,;\n"
    + "hdfs-init-1\tSucceeded\t\thdfs-init,false,0,,,;\n"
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

    assert rows["kafka msgs/day ais.position 2026-11-30"].round1 == str(3 * (120 - 100))
    assert rows["kafka msgs/day ais.position 2026-12-02"].round1 == str(3 * (180 - 150))
    assert "36 files, 2.5 rows per file" in rows["kafka msgs/day ais.position 2026-12-02"].note
    today = rows["kafka msgs/day ais.position 2026-12-03 (today)"]
    assert (today.round1, today.round2) == (str(3 * (198 - 180)), str(3 * (200 - 180)))


def test_a_partition_with_no_message_after_a_day_start_counts_up_to_its_end_offset():
    sections = healthy()
    # No message in partition 2 since 00:00Z today: its offset at that time is its end offset.
    sections[(0, "daystarts")] = (0, DAY_STARTS.replace("ais.position:2:180", ""))

    row = verdicts(sections)["kafka msgs/day ais.position 2026-12-02"]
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


# --- Checks that must not pass silently (cold review of #58) -------------------------------------


def test_the_expected_connectors_are_the_weather_sources_rendered_for_esbjerg():
    ports = yaml.safe_load((REPO / "config" / "ports.yaml").read_text())
    (port,) = [p for p in ports["ports"] if p["id"] == "dkebj"]
    stations = port["weather"]["dmi_station_ids"]
    names = set()
    for path in sorted((REPO / "connect").glob("http-source-*.json")):
        template = json.loads(path.read_text())["name"].replace("{{PORT_ID}}", port["id"])
        names |= {template.replace("{{DMI_STATION_ID}}", s) for s in stations}

    assert set(k8s_health.EXPECTED_CONNECTORS) == names


def test_a_missing_expected_connector_fails():
    present = json.loads(CONNECT)
    del present["open-meteo-marine-dkebj"]
    sections = healthy()
    for round_ in (1, 2):
        sections[(round_, "connect")] = (0, json.dumps(present))
    row = verdicts(sections)["connector: open-meteo-marine-dkebj"]

    assert (row.round2, row.verdict) == ("missing", FAIL)
    assert "not deployed" in row.note


def test_every_expected_workload_has_a_manifest_and_matches_the_pod_names_on_school():
    manifests = "\n".join(p.read_text() for p in (REPO / "infra" / "k8s").rglob("*.yaml"))
    for what, _, _ in k8s_health.EXPECTED_PODS:
        name = f"kafka-to-lake-{what.split()[1]}" if what.startswith("recorder") else what
        assert re.search(rf"^  name: {re.escape(name)}$", manifests, re.MULTILINE), what
    # Each pod name seen on school on 3 Dec 2026 matches exactly one expected pattern.
    for name in RUNNING_PODS:
        assert sum(bool(re.fullmatch(p, name)) for _, p, _ in k8s_health.EXPECTED_PODS) == 1, name


def test_no_pod_listed_fails():
    sections = healthy()
    sections[(2, "pods")] = (0, "No resources found in bd-gr-05 namespace.")
    rows = verdicts(sections)

    assert rows["pods"].verdict == FAIL
    assert "No resources found" in rows["pods"].note


def test_a_missing_api_replica_fails_the_expected_workloads_line():
    sections = healthy()
    for round_ in (1, 2):
        text = "".join(
            line + "\n" for line in PODS.splitlines() if not line.startswith("api-7bdfd9f989-qg6lk")
        )
        sections[(round_, "pods")] = (0, text)
    row = verdicts(sections)["pods: expected workloads"]

    assert row.verdict == FAIL
    assert "api 1/2" in row.note


def test_a_healthy_cluster_has_every_expected_workload():
    row = verdicts(healthy())["pods: expected workloads"]
    total = sum(want for _, _, want in k8s_health.EXPECTED_PODS)

    assert (row.round1, row.round2, row.verdict) == (f"{total}/{total} Running",) * 2 + (OK,)


@pytest.mark.parametrize("read", ["files", "checkpoint"])
def test_a_recorder_read_that_failed_is_a_warning(read):
    sections = healthy()
    for round_ in (1, 2):
        sections[(round_, read)] = (1, "error: read tcp: i/o timeout")
    row = verdicts(sections)["recorder: ais_position newest batch"]

    assert row.verdict == WARN
    assert "could not read" in row.note


@pytest.mark.parametrize(
    ("connected", "silent_for", "verdict"),
    [(1, 10, OK), (0, 10, WARN), (1, 600, WARN)],
)
def test_the_producer_warns_when_its_websocket_is_down_or_silent(connected, silent_for, verdict):
    sections = healthy()
    t2 = T1 + 60
    text = producer(110, 51, t2 - silent_for).replace(
        "ais_websocket_connected 1.0", f"ais_websocket_connected {connected}.0"
    )
    sections[(2, "producer")] = (0, text)

    assert verdicts(sections)["producer: messages sent to Kafka"].verdict == verdict
