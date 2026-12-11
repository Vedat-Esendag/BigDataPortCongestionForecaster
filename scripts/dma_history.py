#!/usr/bin/env python3
"""DMA days -> the history box in the standardized lake zone, one day at a time, raw deleted (#84).

For every day from --from to --to:

1. skip the day if its load log already exists: it was cleaned before (1 Aug to 27 Nov 2026 all
   have one), so a rerun resumes and a finished day is never written again;
2. load: scripts/load_dma.py streams the zip from aisdata.ais.dk to
   /lake/landing/dma/day=<day>/aisdk-<day>.csv (nothing on the pod's disk);
3. clean: spark/jobs/clean_dma.py --box history, Spark in local mode in this pod, writes
   /lake/standardized/ais_positions/source=dma_history/day=<day>/ and the same day in quarantine,
   and last its load log /lake/standardized/_loads/source=dma_history/day=<day>/;
4. check the load log (it exists, and every kept or quarantined row is accounted for), then
   delete the day's landing folder, so the ~3 GB of raw CSV never stays.

A day that fails keeps its landing file, so the next run redoes it. A day whose rows were
written but whose load log is missing (the run stopped in step 3) is redone: clean_dma.py
replaces the day's folders. After --max-failures failed days in a row the run stops, so failing
days can't pile up raw files.

One log line per day: raw bytes (the unzipped CSV), filtered bytes (standardized plus quarantine
Parquet), rows in and kept, and the seconds for load, clean and the whole day. The last line is
a JSON summary.

Exit codes: 0 every day done or skipped; 3 the only problem was days not published yet; 1 at
least one day failed; 2 bad arguments.

It runs in the spark-jobs image (Python 3.10, standard library only) from a ConfigMap, next to
load_dma.py; the Job is infra/k8s/spark/school/one-off/job-dma-history.yaml, started with
make k8s-dma-history FROM=... TO=.... For development, with local zips and a local folder as the
lake (clean then runs spark-submit from PATH):

    python3 -B scripts/dma_history.py --from 2026-10-01 --src-dir data/dma/zips --local-root out
"""

from __future__ import annotations

import argparse
import functools
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Protocol

import load_dma

SOURCE = "dma_history"  # clean_dma.py --box history writes this source
LOG = "[dma-history]"
DEFAULT_LAKE_ROOT = "/lake"
DEFAULT_SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
DEFAULT_APP = "/opt/app/spark"  # jobs/clean_dma.py and dist/common.zip inside the image
DEFAULT_MASTER = "local[4]"
DEFAULT_DRIVER_MEMORY = "6g"
DEFAULT_MAX_FAILURES = 3


def log(message: str) -> None:
    print(f"{LOG} {message}", flush=True)


# --- where a day lives ------------------------------------------------------------------------


@dataclass(frozen=True)
class DayPaths:
    landing: str  # the folder load_dma.py writes, deleted after a good clean
    standardized: str
    quarantine: str
    load_log: str  # written last by clean_dma.py: its presence means the day is done


def day_paths(root: str, day: date) -> DayPaths:
    root = root.rstrip("/")
    d = f"day={day.isoformat()}"
    return DayPaths(
        landing=f"{root}/landing/dma/{d}",
        standardized=f"{root}/standardized/ais_positions/source={SOURCE}/{d}",
        quarantine=f"{root}/quarantine/ais_positions/source={SOURCE}/{d}",
        load_log=f"{root}/standardized/_loads/source={SOURCE}/{d}",
    )


# --- the lake ---------------------------------------------------------------------------------


class Lake(Protocol):
    """What this script needs beyond load_dma's Sink: look, read a load log, sizes, delete."""

    def exists(self, path: str) -> bool: ...

    def read_text_files(self, folder: str) -> str: ...

    def size(self, path: str) -> int: ...

    def delete_tree(self, path: str) -> None: ...


class LocalLake(load_dma.LocalDir):
    """A local folder as the lake, for the tests and for development."""

    def exists(self, path: str) -> bool:
        return Path(path).exists()

    def read_text_files(self, folder: str) -> str:
        files = sorted(p for p in Path(folder).iterdir() if p.is_file() and _visible(p.name))
        return "".join(p.read_text() for p in files)

    def size(self, path: str) -> int:
        target = Path(path)
        if target.is_file():
            return target.stat().st_size
        if not target.exists():
            return 0
        return sum(p.stat().st_size for p in target.rglob("*") if p.is_file())

    def delete_tree(self, path: str) -> None:
        shutil.rmtree(path, ignore_errors=True)


class WebHdfsLake(load_dma.WebHdfs):
    """load_dma's WebHDFS client plus LISTSTATUS, OPEN, GETCONTENTSUMMARY and recursive DELETE."""

    def exists(self, path: str) -> bool:
        status, _, body = self._call("GET", self._url(path, "GETFILESTATUS"))
        if status == 404:
            return False
        if status != 200:
            raise load_dma.remote_error(f"GETFILESTATUS {path}", status, body)
        return True

    def read_text_files(self, folder: str) -> str:
        status, _, body = self._call("GET", self._url(folder, "LISTSTATUS"))
        if status != 200:
            raise load_dma.remote_error(f"LISTSTATUS {folder}", status, body)
        entries = json.loads(body)["FileStatuses"]["FileStatus"]
        names = sorted(
            e["pathSuffix"] for e in entries if e["type"] == "FILE" and _visible(e["pathSuffix"])
        )
        parts = []
        for name in names:
            # OPEN answers 307 with the datanode that serves the bytes.
            path = f"{folder.rstrip('/')}/{name}"
            status, headers, body = self._call("GET", self._url(path, "OPEN"))
            if status == 307 and headers.get("Location"):
                status, _, body = self._call("GET", headers["Location"])
            if status != 200:
                raise load_dma.remote_error(f"OPEN {path}", status, body)
            parts.append(body.decode("utf-8"))
        return "".join(parts)

    def size(self, path: str) -> int:
        status, _, body = self._call("GET", self._url(path, "GETCONTENTSUMMARY"))
        if status == 404:
            return 0
        if status != 200:
            raise load_dma.remote_error(f"GETCONTENTSUMMARY {path}", status, body)
        return int(json.loads(body)["ContentSummary"]["length"])

    def delete_tree(self, path: str) -> None:
        status, _, body = self._call("DELETE", self._url(path, "DELETE", recursive="true"))
        if status != 200:
            raise load_dma.remote_error(f"DELETE {path}", status, body)


def _visible(name: str) -> bool:
    """Spark's and HDFS's own files (_SUCCESS, .crc, hidden temp files) are not data."""
    return not name.startswith(("_", "."))


# --- cleaning ---------------------------------------------------------------------------------


def clean_command(
    day: date,
    spark_submit: str = DEFAULT_SPARK_SUBMIT,
    app: str = DEFAULT_APP,
    master: str = DEFAULT_MASTER,
    driver_memory: str = DEFAULT_DRIVER_MEMORY,
) -> list[str]:
    """spark-submit of clean_dma.py --box history for one day, Spark in local mode in this pod.

    --deploy-mode client because the school spark-defaults.conf says cluster; the UI is off, so
    the load log's "spark" field (shuffle metrics) is null, as in the 1 Aug to 27 Nov run.
    """
    return [
        spark_submit,
        "--master",
        master,
        "--deploy-mode",
        "client",
        "--driver-memory",
        driver_memory,
        "--conf",
        "spark.ui.enabled=false",
        "--py-files",
        f"{app}/dist/common.zip",
        f"{app}/jobs/clean_dma.py",
        "--from",
        day.isoformat(),
        "--to",
        day.isoformat(),
        "--box",
        "history",
    ]


def run_clean(command: list[str]) -> int:
    """Run the clean, its output straight to ours (the Job log), and return its exit code."""
    return subprocess.run(command, check=False).returncode


# --- one day ----------------------------------------------------------------------------------


@dataclass
class DayResult:
    day: str
    status: str  # done, skipped, not_published or failed
    raw_bytes: int = 0
    filtered_bytes: int = 0
    standardized_bytes: int = 0
    quarantine_bytes: int = 0
    rows_in: int = 0
    rows_kept: int = 0
    rows_quarantined: int = 0
    load_seconds: float = 0.0
    clean_seconds: float = 0.0
    seconds: float = 0.0
    error: str = ""


class DayFailed(RuntimeError):
    """A day can't be finished; its landing file is kept for the next run."""


def read_load_log(lake: Lake, paths: DayPaths) -> dict:
    if not lake.exists(paths.load_log):
        raise DayFailed(f"clean wrote no load log at {paths.load_log}")
    lines = [line for line in lake.read_text_files(paths.load_log).splitlines() if line.strip()]
    if len(lines) != 1:
        raise DayFailed(f"expected one line in the load log, found {len(lines)}")
    entry = json.loads(lines[0])
    if entry.get("source") != SOURCE:
        raise DayFailed(f"load log is for source {entry.get('source')!r}, not {SOURCE}")
    if entry.get("balanced") is not True:
        raise DayFailed("load log says the day is not balanced (kept + quarantined != port rows)")
    return entry


def process_day(
    day: date,
    lake: Lake,
    root: str,
    load: Callable[[date], load_dma.DayResult],
    clean: Callable[[date], int],
) -> DayResult:
    """Skip, or load, clean, check and delete the raw day; log one line; never raises."""
    paths = day_paths(root, day)
    result = DayResult(day=day.isoformat(), status="failed")
    started = time.monotonic()
    try:
        if lake.exists(paths.load_log):
            result.status = "skipped"
            log(f"{day} skipped: already done ({paths.load_log} exists)")
            return result

        loaded = load(day)  # logs its own line
        result.load_seconds = loaded.seconds
        if loaded.status == "not_published":
            result.status, result.error = "not_published", loaded.error
            return result
        if loaded.status != "ok":
            raise DayFailed(f"load failed: {loaded.error}")
        result.raw_bytes = loaded.bytes

        t = time.monotonic()
        code = clean(day)
        result.clean_seconds = round(time.monotonic() - t, 1)
        if code != 0:
            raise DayFailed(f"clean_dma.py exited {code}")
        entry = read_load_log(lake, paths)

        # Only now, with the day written and checked, does the raw file go.
        lake.delete_tree(paths.landing)
        if lake.exists(paths.landing):
            raise DayFailed(f"{paths.landing} is still there after the delete")

        result.standardized_bytes = int(entry.get("standardized_bytes") or 0)
        result.quarantine_bytes = int(entry.get("quarantine_bytes") or 0)
        result.filtered_bytes = result.standardized_bytes + result.quarantine_bytes
        result.rows_in = int(entry.get("rows_in") or 0)
        result.rows_kept = int(entry.get("rows_kept") or 0)
        result.rows_quarantined = int(entry.get("rows_quarantined") or 0)
        result.status = "done"
    except Exception as exc:
        result.error = f"{type(exc).__name__}: {exc}"
        log(f"{day} FAILED {result.error} (landing kept, a rerun redoes the day)")
    finally:
        result.seconds = round(time.monotonic() - started, 1)
    if result.status == "done":
        share = result.filtered_bytes / result.raw_bytes if result.raw_bytes else 0.0
        log(
            f"{day} done raw_bytes={result.raw_bytes:,} filtered_bytes={result.filtered_bytes:,} "
            f"({share:.1%}) rows_in={result.rows_in:,} kept={result.rows_kept:,} "
            f"quarantined={result.rows_quarantined:,} load_s={result.load_seconds} "
            f"clean_s={result.clean_seconds} total_s={result.seconds} raw deleted"
        )
    return result


def exit_code(results: list[DayResult]) -> int:
    statuses = {r.status for r in results}
    if "failed" in statuses:
        return load_dma.EXIT_FAILED
    if "not_published" in statuses:
        return load_dma.EXIT_NOT_PUBLISHED
    return load_dma.EXIT_OK


def run(
    days: list[date],
    lake: Lake,
    root: str,
    load: Callable[[date], load_dma.DayResult],
    clean: Callable[[date], int],
    max_failures: int = DEFAULT_MAX_FAILURES,
) -> list[DayResult]:
    """Every day in order; stop after max_failures failed days in a row."""
    results: list[DayResult] = []
    in_a_row = 0
    for day in days:
        result = process_day(day, lake, root, load, clean)
        results.append(result)
        in_a_row = in_a_row + 1 if result.status == "failed" else 0
        if in_a_row >= max_failures:
            log(f"stopping: {in_a_row} days failed in a row, the days after {day} were not tried")
            break
    return results


# --- command line -----------------------------------------------------------------------------


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--to", dest="end", type=date.fromisoformat, help="last day, inclusive (default: --from)"
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--url-template",
        default=os.environ.get("DMA_URL_TEMPLATE", load_dma.DEFAULT_URL_TEMPLATE),
        help="zip URL with {date} (env DMA_URL_TEMPLATE, default %(default)s)",
    )
    source.add_argument("--src-dir", type=Path, help="read local zips aisdk-YYYY-MM-DD.zip")
    dest = parser.add_mutually_exclusive_group()
    dest.add_argument(
        "--webhdfs",
        default=os.environ.get("WEBHDFS_URL", load_dma.DEFAULT_WEBHDFS),
        help="WebHDFS namenode URL (env WEBHDFS_URL, default %(default)s)",
    )
    dest.add_argument("--local-root", type=Path, help="a local folder as the lake root")
    parser.add_argument(
        "--hdfs-user",
        default=os.environ.get("HDFS_USER", load_dma.DEFAULT_HDFS_USER),
        help="HDFS user (env HDFS_USER, default %(default)s)",
    )
    parser.add_argument(
        "--lake-root",
        default=os.environ.get("LAKE_ROOT", DEFAULT_LAKE_ROOT),
        help="the lake's root folder on HDFS (env LAKE_ROOT, default %(default)s)",
    )
    parser.add_argument(
        "--spark-submit", default=os.environ.get("SPARK_SUBMIT", DEFAULT_SPARK_SUBMIT)
    )
    parser.add_argument("--app", default=os.environ.get("SPARK_APP", DEFAULT_APP))
    parser.add_argument("--master", default=os.environ.get("SPARK_MASTER", DEFAULT_MASTER))
    parser.add_argument(
        "--driver-memory", default=os.environ.get("SPARK_DRIVER_MEMORY", DEFAULT_DRIVER_MEMORY)
    )
    parser.add_argument(
        "--max-failures",
        type=int,
        default=DEFAULT_MAX_FAILURES,
        help="stop after this many failed days in a row (default %(default)s)",
    )
    args = parser.parse_args(argv)
    if args.end is None:
        args.end = args.start
    if args.end < args.start:
        parser.error("--to must not be before --from")
    if args.max_failures < 1:
        parser.error("--max-failures must be at least 1")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"
    if args.src_dir is not None:
        open_zip = functools.partial(load_dma.local_zip, args.src_dir)
    else:
        open_zip = functools.partial(load_dma.remote_zip, args.url_template)
    if args.local_root is not None:
        lake: Lake = LocalLake()
        root = str(args.local_root)
    else:
        lake = WebHdfsLake(args.webhdfs, args.hdfs_user)
        root = args.lake_root
    landing = f"{root.rstrip('/')}/landing/dma"

    def load(day: date) -> load_dma.DayResult:
        return load_dma.run_day(day, open_zip, lake, landing, run_id)

    def clean(day: date) -> int:
        return run_clean(
            clean_command(day, args.spark_submit, args.app, args.master, args.driver_memory)
        )

    days = list(load_dma.daterange(args.start, args.end))
    log(f"run {run_id}: {len(days)} days {args.start} to {args.end}, lake {root}, {args.master}")
    results = run(days, lake, root, load, clean, args.max_failures)
    code = exit_code(results)
    counts = {s: sum(r.status == s for r in results) for s in sorted({r.status for r in results})}
    summary = {
        "run_id": run_id,
        "exit_code": code,
        "counts": counts,
        "raw_bytes": sum(r.raw_bytes for r in results),
        "filtered_bytes": sum(r.filtered_bytes for r in results),
        "days": [asdict(r) for r in results],
    }
    log(f"summary {json.dumps(summary)}")
    return code


if __name__ == "__main__":
    sys.exit(main())
