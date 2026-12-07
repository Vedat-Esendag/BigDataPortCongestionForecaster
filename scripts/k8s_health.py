"""Verdicts and the table for infra/k8s/health.sh (make k8s-health).

health.sh does every read on the school cluster and pipes the raw output here, one section per
read, each starting with a header line:

    @@ <round> <name> <exit code of the read> <epoch seconds when the read ended>

Round 0 holds what is read once (the settings and the day-start offsets), rounds 1 and 2 the
reads that are repeated GAP seconds apart. Ages and gaps are counted from the time of each read,
on the clock of the machine that runs health.sh; a batch age compares that clock with the file
times of the namenode, so it assumes both clocks are right. This module only parses that text
and prints one line per check: it starts no process and opens no connection
(scripts/tests/test_k8s_health.py). Exit code 1 if any line is FAIL, else 0.
"""

from __future__ import annotations

import calendar
import json
import re
import sys
import time
from dataclasses import dataclass

# The topics the four recorders read (infra/k8s/spark/school/recorder-*.yaml).
TOPICS = ("ais.position", "ais.static", "weather.forecast", "weather.observation")

# kafka_to_lake.py runs a batch every --trigger when there is new data. Its default is "1 minute"
# and no recorder sets --trigger (the tests keep these in step).
TRIGGER_SECONDS = 60
# The newest recorder batch may be this old before the line is WARN; twice as old is FAIL.
# ais.position: positions arrive every few seconds, so a batch every minute; 5 missed triggers.
# ais.static: static messages are rarer, so minutes without a batch happen (gaps of up to 3 min
# between the last 100 batches on 3 Dec 2026); 10 missed triggers.
# Weather: a batch only after a poll, so the poll period plus WEATHER_SLACK_SECONDS.
AIS_BATCH_LIMIT_SECONDS = {"ais.position": 5 * TRIGGER_SECONDS, "ais.static": 10 * TRIGGER_SECONDS}
WEATHER_SLACK_SECONDS = 5 * TRIGGER_SECONDS
# Poll periods of connect/http-source-*.json, used only if the deployed configs can't be read.
DEFAULT_POLL_SECONDS = {"weather.forecast": 3600, "weather.observation": 600}

# The three weather sources deployed on school (connect/http-source-*.json for port dkebj and
# DMI station 06080; the tests keep this in step). A missing one is a FAIL.
EXPECTED_CONNECTORS = ("dmi-wind-dkebj-06080", "open-meteo-marine-dkebj", "open-meteo-wind-dkebj")
# The pods the analysis and the live chain need, as (what, pod name pattern, how many). Each must
# have that many Running and ready pods. Redis and ksqlDB run too, but nothing of ours needs them.
_RS = r"-[a-z0-9]{5,10}-[a-z0-9]{5}"  # a Deployment's pod: <name>-<replicaset hash>-<suffix>
EXPECTED_PODS = (
    ("ais-producer", r"ais-producer" + _RS, 1),
    ("kafka", r"kafka-0", 1),
    ("schema-registry", r"schema-registry" + _RS, 1),
    ("kafka-connect", r"kafka-connect" + _RS, 1),
    ("hdfs-namenode", r"hdfs-namenode-0", 1),
    ("hdfs-datanode", r"hdfs-datanode-0", 1),
    *(
        item
        for topic in ("ais-position", "ais-static", "weather-forecast", "weather-observation")
        for item in (
            (f"recorder {topic} driver", f"kafka-to-lake-{topic}-0", 1),
            (f"recorder {topic} executor", f"kafka-to-lake-{topic}-[0-9a-f]+-exec-[0-9]+", 1),
        )
    ),
    ("cassandra", r"cassandra-0", 1),
    ("api", r"api" + _RS, 2),
    ("dashboard", r"dashboard" + _RS, 1),
)
# The producer's websocket must be connected and its last message this recent.
PRODUCER_SILENCE_SECONDS = 5 * 60

ROW_DAYS = 3  # complete UTC days in the Kafka messages-per-day lines, besides today
RESTART_WINDOW_SECONDS = 24 * 3600
DAY_MS = 86_400_000

OK, WARN, FAIL = "OK", "WARN", "FAIL"


@dataclass
class Section:
    rc: int
    text: str
    at: float | None = None  # when the read ended, epoch seconds

    @property
    def error(self) -> str:
        """The last non-empty output line, to show why a read failed."""
        lines = [line.strip() for line in self.text.splitlines() if line.strip()]
        return lines[-1][:120] if lines else f"exit code {self.rc}, no output"


@dataclass
class Row:
    check: str
    round1: str
    round2: str
    verdict: str
    note: str


Sections = dict[tuple[int, str], Section]


def parse_sections(stream: str) -> Sections:
    sections: Sections = {}
    key, rc, at, lines = None, 0, None, []
    for line in stream.splitlines():
        header = re.fullmatch(r"@@ (\d+) (\S+) (-?\d+)(?: (\d+))?", line)
        if header:
            if key:
                sections[key] = Section(rc, "\n".join(lines), at)
            key, rc, lines = (int(header[1]), header[2]), int(header[3]), []
            at = float(header[4]) if header[4] else None
        elif key:
            lines.append(line)
    if key:
        sections[key] = Section(rc, "\n".join(lines), at)
    return sections


def _at(sections: Sections, name: str, t: dict[int, float]) -> tuple[float, float]:
    """When the reads of both rounds ended (the round start if not known)."""
    times = []
    for round_ in (1, 2):
        section = sections.get((round_, name))
        times.append(section.at if section and section.at else t[round_])
    return times[0], times[1]


def _ok(sections: Sections, key: tuple[int, str]) -> Section | None:
    section = sections.get(key)
    return section if section and section.rc == 0 else None


def _why(sections: Sections, key: tuple[int, str]) -> str:
    section = sections.get(key)
    return f"could not read: {section.error}" if section else "not read"


def _stamp(seconds: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%SZ", time.gmtime(seconds))


def _day(ms: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(ms // 1000))


def _age(seconds: float) -> str:
    seconds = max(0, round(seconds))
    if seconds < 120:
        return f"{seconds} s"
    if seconds < 7200:
        return f"{seconds // 60} min"
    return f"{seconds / 3600:.1f} h"


# --- Parsers: raw output of one read -> values --------------------------------------------------


def parse_metrics(text: str) -> dict[str, float]:
    """Prometheus text -> {'name{labels}': value} for the ais_* samples."""
    samples = {}
    for line in text.splitlines():
        if line.startswith("ais_"):
            name, _, value = line.rpartition(" ")
            samples[name] = float(value)
    return samples


def parse_offsets(text: str) -> dict[str, dict[int, int]]:
    """kafka-get-offsets lines 'topic:partition:offset' -> {topic: {partition: offset}}."""
    offsets: dict[str, dict[int, int]] = {}
    for topic, partition, offset in re.findall(r"^([\w.-]+):(\d+):(\d+)$", text, re.MULTILINE):
        offsets.setdefault(topic, {})[int(partition)] = int(offset)
    return offsets


def parse_day_starts(text: str) -> dict[int, dict[int, int]]:
    """'T <ms>' followed by the offsets at that time -> {ms: {partition: offset}} (ais.position).

    A partition is missing when it has no message at or after that time.
    """
    starts: dict[int, dict[int, int]] = {}
    for block in re.split(r"^T ", text, flags=re.MULTILINE)[1:]:
        ms, _, rest = block.partition("\n")
        starts[int(ms)] = parse_offsets(rest).get("ais.position", {})
    return starts


def parse_commits(text: str) -> dict[str, tuple[int, float]]:
    """hdfs dfs -stat '%F|%n|%Y' of each checkpoint folder, then of its commits/* files.

    -> {topic: (newest batch id, its commit time in epoch seconds)}
    """
    newest: dict[str, tuple[int, float]] = {}
    topic = None
    for line in text.splitlines():
        parts = line.strip().split("|")
        if len(parts) != 3:
            continue
        kind, name, mtime = parts
        if kind == "directory":
            topic = name
        elif topic and name.isdigit() and mtime.isdigit():
            batch = (int(name), int(mtime) / 1000)
            if batch > newest.get(topic, (-1, 0.0)):
                newest[topic] = batch
    return newest


def parse_counts(text: str) -> dict[tuple[str, str], tuple[int, int]]:
    """hdfs dfs -count of /lake/raw/*/day=* -> {(dataset, day): (files, bytes)}."""
    counts = {}
    pattern = r"^\s*\d+\s+(\d+)\s+(\d+)\s+\S*/lake/raw/([^/\s]+)/day=(\d{4}-\d{2}-\d{2})$"
    for files, size, dataset, day in re.findall(pattern, text, re.MULTILINE):
        counts[(dataset, day)] = (int(files), int(size))
    return counts


def parse_checkpoint(text: str) -> dict[str, dict[int, int]]:
    """The checkpoint offsets files (v1, batch metadata, then {"topic":{"partition":offset}})."""
    found = {}
    for topic, body in re.findall(r'\{"([\w.-]+)":(\{"\d+":\d+(?:,"\d+":\d+)*\})\}', text):
        found[topic] = {int(p): int(o) for p, o in json.loads(body).items()}
    return found


def parse_json(text: str) -> dict | None:
    start = text.find("{")
    if start < 0:
        return None
    try:
        value, _ = json.JSONDecoder().raw_decode(text[start:])
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


@dataclass
class Container:
    name: str
    ready: bool
    restarts: int
    finished_at: float | None  # last termination, epoch seconds
    reason: str  # of the last termination
    waiting: str  # why the container is waiting now, if it is


@dataclass
class Pod:
    name: str
    phase: str
    deleting: bool
    containers: list[Container]


def _epoch(iso: str) -> float | None:
    try:
        return float(calendar.timegm(time.strptime(iso, "%Y-%m-%dT%H:%M:%SZ")))
    except ValueError:
        return None


def parse_pods(text: str) -> dict[str, Pod]:
    """The jsonpath lines of health.sh: name, phase, deletionTimestamp, then per container
    'name,ready,restartCount,lastState.terminated.finishedAt,...reason,state.waiting.reason;'."""
    pods = {}
    for line in text.splitlines():
        fields = line.split("\t")
        if len(fields) != 4:
            continue
        name, phase, deleting, statuses = fields
        containers = []
        for status in filter(None, statuses.split(";")):
            parts = status.split(",")
            if len(parts) != 6 or not parts[2].isdigit():
                continue
            cname, ready, restarts, finished, reason, waiting = parts
            containers.append(
                Container(cname, ready == "true", int(restarts), _epoch(finished), reason, waiting)
            )
        pods[name] = Pod(name, phase, bool(deleting), containers)
    return pods


# --- Checks: values of both rounds -> rows -------------------------------------------------------


def poll_periods(sections: Sections) -> dict[str, int]:
    """Seconds between polls for each topic the deployed connectors write (shortest wins)."""
    periods: dict[str, int] = {}
    for round_ in (1, 2):
        section = _ok(sections, (round_, "connect"))
        connectors = parse_json(section.text) if section else None
        for info in (connectors or {}).values():
            period = str(info.get("period_ms", ""))
            for topic in str(info.get("topic", "")).split(","):
                if topic and period.isdigit():
                    seconds = int(period) // 1000
                    periods[topic] = min(seconds, periods.get(topic, seconds))
        if periods:
            break
    return periods


def check_producer(sections: Sections, t: dict[int, float]) -> list[Row]:
    name = "producer: messages sent to Kafka"
    t1, t2 = _at(sections, "producer", t)
    s1, s2 = _ok(sections, (1, "producer")), _ok(sections, (2, "producer"))
    m1 = parse_metrics(s1.text) if s1 else {}
    m2 = parse_metrics(s2.text) if s2 else {}

    def sent(samples: dict[str, float]) -> dict[str, float]:
        prefix = 'ais_messages_produced_total{topic="'
        return {k[len(prefix) : -2]: v for k, v in samples.items() if k.startswith(prefix)}

    a, b = sent(m1), sent(m2)
    if not a or not b:
        key = (1, "producer") if not a else (2, "producer")
        return [Row(name, "?", "?", FAIL, _why(sections, key))]
    total1, total2 = sum(a.values()), sum(b.values())
    per_topic = ", ".join(f"{t} +{b.get(t, 0) - a.get(t, 0):.0f}" for t in sorted(b))
    is_connected = m2.get("ais_websocket_connected") == 1
    connected = "websocket " + ("connected" if is_connected else "DOWN")
    last = m2.get("ais_last_message_timestamp_seconds", 0)
    silence = t2 - last
    note = f"{per_topic} in {t2 - t1:.0f} s; {connected}; last message {_age(silence)} old"
    if total2 > total1 and (not is_connected or silence > PRODUCER_SILENCE_SECONDS):
        verdict = WARN
        limit = _age(PRODUCER_SILENCE_SECONDS)
        note += f"; the websocket must be connected and the last message under {limit} old"
    elif total2 > total1:
        verdict = OK
    elif total2 < total1:
        verdict, note = WARN, "counter went down: the producer restarted between the rounds"
    else:
        verdict, note = FAIL, f"nothing sent in {t2 - t1:.0f} s; {connected}"
    return [Row(name, f"{total1:.0f}", f"{total2:.0f}", verdict, note)]


def check_kafka(
    sections: Sections, t: dict[int, float], periods: dict[str, int]
) -> tuple[list[Row], dict[int, dict[str, dict[int, int]]]]:
    s1, s2 = _ok(sections, (1, "offsets")), _ok(sections, (2, "offsets"))
    ends = {1: parse_offsets(s1.text) if s1 else {}, 2: parse_offsets(s2.text) if s2 else {}}
    t1, t2 = _at(sections, "offsets", t)
    gap = round(t2 - t1)
    rows = []
    for topic in TOPICS:
        name = f"kafka end offset: {topic}"
        if topic not in ends[1] or topic not in ends[2]:
            key = (1, "offsets") if topic not in ends[1] else (2, "offsets")
            why = _why(sections, key) if not _ok(sections, key) else "topic not found"
            rows.append(Row(name, "?", "?", FAIL, why))
            continue
        a, b = sum(ends[1][topic].values()), sum(ends[2][topic].values())
        period = periods.get(topic)
        if topic == "ais.position":
            expected = "expected: new positions every minute"
        elif topic == "ais.static":
            expected = "expected: static messages most minutes, quiet minutes happen"
        elif period:
            expected = f"expected: one poll every {period} s"
        else:
            expected = "no deployed connector writes this topic"
        if b > a:
            verdict, note = OK, f"+{b - a} in {gap} s; {expected}"
        elif b < a:
            verdict, note = FAIL, "end offset went down: was the topic recreated?"
        elif topic == "ais.position":
            verdict, note = FAIL, f"unchanged for {gap} s; {expected}"
        elif topic == "ais.static" or not period:
            verdict, note = WARN, f"unchanged for {gap} s; {expected}"
        elif gap < period:
            verdict, note = OK, f"unchanged, normal: gap {gap} s is shorter than the poll period"
            note += f" {period} s; freshness: see the recorder line"
        else:
            verdict, note = FAIL, f"unchanged for {gap} s; {expected}"
        rows.append(Row(name, str(a), str(b), verdict, note))
    return rows, ends


def check_connectors(sections: Sections) -> list[Row]:
    found = {}
    for round_ in (1, 2):
        section = _ok(sections, (round_, "connect"))
        found[round_] = parse_json(section.text) if section else None
    if found[1] is None or found[2] is None:
        key = (1, "connect") if found[1] is None else (2, "connect")
        return [Row("connectors", "?", "?", FAIL, _why(sections, key))]
    names = sorted(set(found[1]) | set(found[2]) | set(EXPECTED_CONNECTORS))

    def state(info: dict | None) -> tuple[str, bool]:
        if not info:
            return "missing", False
        tasks = info.get("tasks") or []
        running = sum(task == "RUNNING" for task in tasks)
        healthy = info.get("state") == "RUNNING" and tasks and running == len(tasks)
        return f"{info.get('state')}, {running}/{len(tasks)} tasks RUNNING", bool(healthy)

    rows = []
    for name in names:
        (cell1, ok1), (cell2, ok2) = state(found[1].get(name)), state(found[2].get(name))
        info = found[2].get(name) or found[1].get(name) or {}
        period = str(info.get("period_ms", ""))
        note = f"writes {info.get('topic', '?')}"
        if period.isdigit():
            note += f", polls every {int(period) // 1000} s"
        verdict = OK if ok1 and ok2 else FAIL
        if name in EXPECTED_CONNECTORS and not (found[1].get(name) and found[2].get(name)):
            note = "expected on school (connect/http-source-*.json), not deployed"
        elif verdict == FAIL:
            note = "connector and every task must be RUNNING; " + note
        elif name not in EXPECTED_CONNECTORS:
            note += "; not one of the expected weather sources"
        rows.append(Row(f"connector: {name}", cell1, cell2, verdict, note))
    return rows


def batch_limit(topic: str, periods: dict[str, int]) -> tuple[int, str]:
    if topic in AIS_BATCH_LIMIT_SECONDS:
        limit = AIS_BATCH_LIMIT_SECONDS[topic]
        return limit, f"{limit // TRIGGER_SECONDS} triggers of {TRIGGER_SECONDS} s"
    period = periods.get(topic, DEFAULT_POLL_SECONDS.get(topic, 3600))
    return period + WEATHER_SLACK_SECONDS, f"poll {period} s + {WEATHER_SLACK_SECONDS} s"


def check_recorders(
    sections: Sections,
    t: dict[int, float],
    periods: dict[str, int],
    ends: dict[int, dict[str, dict[int, int]]],
    today: str,
) -> list[Row]:
    # hdfs dfs exits non-zero when one of its paths is missing, but still prints the others:
    # these are parsed whatever the exit code, and a recorder missing from the output fails.
    commits, counts, positions = {}, {}, {}
    for round_ in (1, 2):
        section = sections.get((round_, "commits"))
        commits[round_] = parse_commits(section.text) if section else {}
        section = sections.get((round_, "files"))
        # Nothing parsed means the count failed: unknown ("?"), not 0 files.
        counts[round_] = (parse_counts(section.text) if section else {}) or None
        section = sections.get((round_, "checkpoint"))
        positions[round_] = parse_checkpoint(section.text) if section else {}
    rows = []
    for topic in TOPICS:
        dataset = topic.replace(".", "_")
        name = f"recorder: {dataset} newest batch"
        if topic not in commits[1] or topic not in commits[2]:
            key = (1, "commits") if topic not in commits[1] else (2, "commits")
            why = "no committed batch found"
            if not _ok(sections, key):
                why += f" ({_why(sections, key)})"
            rows.append(Row(name, "?", "?", FAIL, why))
            continue
        cells, ages = [], []
        read_at = _at(sections, "commits", t)
        for round_ in (1, 2):
            batch, committed = commits[round_][topic]
            ages.append(read_at[round_ - 1] - committed)
            cells.append(f"#{batch}, {_age(ages[-1])} old")
        limit, why = batch_limit(topic, periods)
        age = ages[1]
        verdict = OK if age <= limit else WARN if age <= 2 * limit else FAIL
        files = [
            "?" if counts[r] is None else str(counts[r].get((dataset, today), (0, 0))[0])
            for r in (1, 2)
        ]
        note = f"WARN over {_age(limit)} ({why}), FAIL over {_age(2 * limit)}"
        note += f"; today's files {files[0]} -> {files[1]}"
        committed_at, end = positions[2].get(topic), ends[2].get(topic)
        if committed_at and end:
            lag = sum(max(0, end[p] - committed_at.get(p, 0)) for p in end)
            note += f"; Kafka holds {lag} message{'s' if lag != 1 else ''} not committed yet"
        unread = []
        if "?" in files:
            unread.append("today's files")
        if not committed_at:
            unread.append("the committed offsets")
        if unread and verdict == OK:
            verdict = WARN
        if unread:
            note += f"; could not read {' and '.join(unread)}"
        rows.append(Row(name, cells[0], cells[1], verdict, note))
    return rows


def _running(pods: dict[str, Pod], pattern: str) -> int:
    return sum(
        bool(re.fullmatch(pattern, pod.name))
        and pod.phase == "Running"
        and not pod.deleting
        and bool(pod.containers)
        and all(c.ready for c in pod.containers)
        for pod in pods.values()
    )


def check_expected_pods(before: dict[str, Pod], after: dict[str, Pod]) -> list[Row]:
    """One line: are all the pods the system needs Running and ready, in both rounds?"""
    missing = []
    for what, pattern, want in EXPECTED_PODS:
        have = min(_running(before, pattern), _running(after, pattern))
        if have < want:
            missing.append(f"{what} {have}/{want}")
    total = sum(want for _, _, want in EXPECTED_PODS)
    cells = [
        f"{sum(min(_running(pods, p), w) for _, p, w in EXPECTED_PODS)}/{total} Running"
        for pods in (before, after)
    ]
    if missing:
        return [
            Row(
                "pods: expected workloads",
                *cells,
                FAIL,
                "missing or not ready: " + ", ".join(missing),
            )
        ]
    note = (
        "producer, Kafka, Schema Registry, Connect, HDFS, 4 recorders, Cassandra, 2 API, dashboard"
    )
    return [Row("pods: expected workloads", *cells, OK, note)]


def check_pods(sections: Sections, t: dict[int, float]) -> list[Row]:
    s1, s2 = _ok(sections, (1, "pods")), _ok(sections, (2, "pods"))
    t2 = _at(sections, "pods", t)[1]
    if not s1 or not s2:
        key = (1, "pods") if not s1 else (2, "pods")
        return [Row("pods", "?", "?", FAIL, _why(sections, key))]
    before, after = parse_pods(s1.text), parse_pods(s2.text)
    if not before or not after:
        key = (1, "pods") if not before else (2, "pods")
        why = sections[key].error if key in sections else "no output"
        return [Row("pods", str(len(before)), str(len(after)), FAIL, f"no pod listed: {why}")]
    rows, completed = [], []
    for name in sorted(set(before) | set(after)):
        pod = after.get(name)
        if pod is None:
            rows.append(Row(f"pod: {name}", "present", "gone", WARN, "gone in round 2"))
            continue
        if pod.phase == "Succeeded":
            completed.append(name)
            continue
        restarts2 = sum(c.restarts for c in pod.containers)
        old = before.get(name)
        restarts1 = sum(c.restarts for c in old.containers) if old else 0
        finished = [c for c in pod.containers if c.finished_at is not None]
        last = max(finished, key=lambda c: c.finished_at or 0) if finished else None
        waiting = ", ".join(c.waiting for c in pod.containers if c.waiting)
        if pod.phase != "Running" or pod.deleting or not pod.containers:
            verdict, note = FAIL, f"phase {pod.phase}" + (", being deleted" if pod.deleting else "")
        elif not all(c.ready for c in pod.containers):
            verdict, note = FAIL, "not ready" + (f" ({waiting})" if waiting else "")
        elif last and last.finished_at and t2 - last.finished_at < RESTART_WINDOW_SECONDS:
            verdict = WARN
            note = f"restarted {_age(t2 - last.finished_at)} ago"
            note += f" ({last.name}: {last.reason or 'no reason given'})"
        elif restarts2 > restarts1:
            verdict, note = WARN, "restarted during the check"
        else:
            verdict = OK
            note = "no restart" if not restarts2 else "last restart over 24 h ago"
        if last and last.finished_at:
            note += f"; last terminated {_stamp(last.finished_at)}"
        rows.append(
            Row(f"pod: {name}", f"{restarts1} restarts", f"{restarts2} restarts", verdict, note)
        )
    rows.extend(check_expected_pods(before, after))
    if completed:
        rows.append(
            Row(
                "pods: completed (one-off Jobs)",
                str(len(completed)),
                str(len(completed)),
                OK,
                ", ".join(completed),
            )
        )
    return rows


ROWS_CHECK = "kafka msgs/day ais.position"


def check_rows(
    sections: Sections,
    ends: dict[int, dict[str, dict[int, int]]],
    today_ms: int,
) -> list[Row]:
    """Kafka messages per UTC day in ais.position: an approximation of the rows per day in
    /lake/raw/ais_position (the lake files rows by event time, Kafka by its own timestamp)."""
    section = _ok(sections, (0, "daystarts"))
    end1, end2 = ends[1].get("ais.position"), ends[2].get("ais.position")
    if not section or not end1 or not end2:
        why = _why(sections, (0, "daystarts")) if not section else "end offsets not read"
        return [Row(ROWS_CHECK, "?", "?", FAIL, why)]
    starts = parse_day_starts(section.text)
    files_section = sections.get((2, "files"))
    counts = parse_counts(files_section.text) if files_section else {}

    def offset_sum(ms: int) -> int | None:
        if ms not in starts:
            return None
        # No message at or after that time in a partition: all of it is earlier.
        return sum(starts[ms].get(p, end) for p, end in end1.items())

    def files_note(day: str, rows: int) -> str:
        files = counts.get(("ais_position", day), (0, 0))[0]
        per_file = f", {rows / files:.1f} rows per file" if files else ""
        return f"; {files} files{per_file}"

    method = "approx rows/day in the lake: Kafka messages with a Kafka timestamp on this UTC day"
    out = []
    for back in range(ROW_DAYS, 0, -1):
        start, end = today_ms - back * DAY_MS, today_ms - (back - 1) * DAY_MS
        a, b = offset_sum(start), offset_sum(end)
        day = _day(start)
        if a is None or b is None:
            out.append(Row(f"{ROWS_CHECK} {day}", "?", "-", FAIL, "day start not read"))
            continue
        verdict = OK if b > a else WARN
        out.append(
            Row(
                f"{ROWS_CHECK} {day}",
                str(b - a),
                "-",
                verdict,
                method + files_note(day, b - a),
            )
        )
    start = offset_sum(today_ms)
    day = _day(today_ms)
    if start is None:
        return [*out, Row(f"{ROWS_CHECK} {day}", "?", "?", FAIL, "day start not read")]
    c1, c2 = sum(end1.values()) - start, sum(end2.values()) - start
    verdict = OK if c2 > c1 else WARN
    out.append(
        Row(
            f"{ROWS_CHECK} {day} (today)",
            str(c1),
            str(c2),
            verdict,
            method + " so far" + files_note(day, c2),
        )
    )
    return out


def evaluate(sections: Sections) -> tuple[list[Row], dict[str, str]]:
    meta = dict(
        line.split("=", 1)
        for line in sections.get((0, "meta"), Section(0, "")).text.splitlines()
        if "=" in line
    )
    t = {}
    for round_ in (1, 2):
        section = sections.get((round_, "time"))
        t[round_] = float(section.text.strip()) if section else time.time()
    today_ms = int(meta.get("today_ms", int(t[1]) // 86400 * DAY_MS))
    periods = poll_periods(sections)
    kafka_rows, ends = check_kafka(sections, t, periods)
    rows = [
        *check_producer(sections, t),
        *kafka_rows,
        *check_connectors(sections),
        *check_recorders(sections, t, periods, ends, _day(today_ms)),
        *check_pods(sections, t),
        *check_rows(sections, ends, today_ms),
    ]
    info = {"round 1": _stamp(t[1]), "round 2": _stamp(t[2]), "apart": f"{t[2] - t[1]:.0f} s"}
    return rows, info


def render(rows: list[Row], info: dict[str, str]) -> str:
    header = Row("check", "round 1", "round 2", "verdict", "note")
    table = [header, *rows]
    columns = ("check", "round1", "round2", "verdict")
    widths = [max(len(getattr(r, column)) for r in table) for column in columns]

    def line(r: Row) -> str:
        cells = (r.check, r.round1, r.round2, r.verdict)
        return " | ".join(cells[i].ljust(widths[i]) for i in range(4)) + " | " + r.note

    counts = {v: sum(r.verdict == v for r in rows) for v in (OK, WARN, FAIL)}
    out = [
        f"Round 1 at {info['round 1']}, round 2 at {info['round 2']} ({info['apart']} apart).",
        "",
        line(header),
        "-+-".join("-" * w for w in widths) + "-+-" + "-" * 4,
        *(line(r) for r in rows),
        "",
        f"{counts[OK]} OK, {counts[WARN]} WARN, {counts[FAIL]} FAIL.",
    ]
    return "\n".join(out)


def main() -> int:
    rows, info = evaluate(parse_sections(sys.stdin.read()))
    print(render(rows, info))
    return 1 if any(r.verdict == FAIL for r in rows) else 0


if __name__ == "__main__":
    sys.exit(main())
