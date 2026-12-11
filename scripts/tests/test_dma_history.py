"""dma_history: skip done days, load, clean, check the load log, delete the raw day, resume."""

from __future__ import annotations

import functools
import json
import zipfile
from datetime import date
from pathlib import Path

import pytest

import dma_history
import load_dma

HEADER = (
    "# Timestamp,Type of mobile,MMSI,Latitude,Longitude,Navigational status,ROT,SOG,COG,Heading,"
    "IMO,Callsign,Name,Ship type,Cargo type,Width,Length,Type of position fixing device,Draught,"
    "Destination,ETA,Data source type,A,B,C,D"
)
ROW = (
    "01/12/2025 00:00:01,Class A,219000001,55.4,8.4,Under way using engine,0.0,10.2,180.0,181,"
    'Unknown,OXAB2,"ONE",Cargo,,32,200,GPS,10.5,"DKEBJ",02/12/2025 08:00:00,AIS,10,190,16,16'
)
D1, D2, D3 = date(2025, 12, 1), date(2025, 12, 2), date(2025, 12, 3)


@pytest.fixture(autouse=True)
def quiet_env(monkeypatch):
    for name in ("DMA_URL_TEMPLATE", "WEBHDFS_URL", "HDFS_USER", "LAKE_ROOT"):
        monkeypatch.delenv(name, raising=False)


def make_zips(folder: Path, *days: date, rows: int = 5) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for day in days:
        content = "\n".join([HEADER, *[ROW] * rows]) + "\n"
        with zipfile.ZipFile(folder / f"aisdk-{day}.zip", "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr(f"aisdk-{day}.csv", content)
    return folder


def write_day(root: Path, day: date, *, balanced: bool = True, log: bool = True) -> None:
    """What clean_dma.py --box history writes for a day: Parquet folders, then the load log."""
    paths = dma_history.day_paths(str(root), day)
    for folder, size in ((paths.standardized, 700), (paths.quarantine, 300)):
        Path(folder).mkdir(parents=True, exist_ok=True)
        (Path(folder) / "part-00000.parquet").write_bytes(b"x" * size)
    if log:
        Path(paths.load_log).mkdir(parents=True, exist_ok=True)
        (Path(paths.load_log) / "_SUCCESS").write_text("")
        entry = {
            "day": day.isoformat(),
            "source": "dma_history",
            "rows_in": 5,
            "rows_kept": 4,
            "rows_quarantined": 1,
            "standardized_bytes": 700,
            "quarantine_bytes": 300,
            "balanced": balanced,
        }
        (Path(paths.load_log) / "part-00000.txt").write_text(json.dumps(entry) + "\n")


class FakeClean:
    """Stands in for spark-submit clean_dma.py: writes the day (or fails) and records the call."""

    def __init__(self, root: Path, fail: set[date] = frozenset(), **write_kwargs):
        self.root, self.fail, self.write_kwargs, self.days = root, fail, write_kwargs, []

    def __call__(self, day: date) -> int:
        self.days.append(day)
        landing = Path(dma_history.day_paths(str(self.root), day).landing)
        assert (landing / f"aisdk-{day}.csv").is_file(), "clean runs only after the load"
        if day in self.fail:
            return 1
        write_day(self.root, day, **self.write_kwargs)
        return 0


def runner(tmp_path: Path, zips: Path, clean: FakeClean, max_failures: int = 3):
    lake = dma_history.LocalLake()
    root = str(tmp_path / "lake")
    open_zip = functools.partial(load_dma.local_zip, zips)
    loaded: list[date] = []

    def load(day: date) -> load_dma.DayResult:
        loaded.append(day)
        return load_dma.run_day(day, open_zip, lake, f"{root}/landing/dma", "test")

    def go(days: list[date]) -> list[dma_history.DayResult]:
        return dma_history.run(days, lake, root, load, clean, max_failures)

    return go, loaded


def test_a_new_day_is_loaded_cleaned_checked_and_its_raw_file_deleted(tmp_path, capsys):
    root = tmp_path / "lake"
    clean = FakeClean(root)
    go, loaded = runner(tmp_path, make_zips(tmp_path / "zips", D1), clean)

    [result] = go([D1])

    assert result.status == "done"
    assert loaded == [D1] and clean.days == [D1]
    paths = dma_history.day_paths(str(root), D1)
    assert not Path(paths.landing).exists()  # the raw day is gone
    assert Path(paths.standardized).is_dir() and Path(paths.load_log).is_dir()
    assert result.raw_bytes == len(HEADER) + 1 + 5 * (len(ROW) + 1)
    assert result.filtered_bytes == 1000
    assert (result.rows_in, result.rows_kept, result.rows_quarantined) == (5, 4, 1)
    line = next(x for x in capsys.readouterr().out.splitlines() if " done " in x)
    assert "raw_bytes=" in line and "filtered_bytes=1,000" in line and "raw deleted" in line


def test_a_day_with_a_load_log_is_skipped_and_its_landing_never_touched(tmp_path):
    """1 Aug to 27 Nov 2026: written, logged, and their landing files still there."""
    root = tmp_path / "lake"
    write_day(root, D1)
    landing = Path(dma_history.day_paths(str(root), D1).landing)
    landing.mkdir(parents=True)
    (landing / f"aisdk-{D1}.csv").write_text("old raw\n")
    before = {p: p.read_bytes() for p in (tmp_path / "lake").rglob("*") if p.is_file()}
    clean = FakeClean(root)
    go, loaded = runner(tmp_path, make_zips(tmp_path / "zips", D1), clean)

    [result] = go([D1])

    assert result.status == "skipped"
    assert loaded == [] and clean.days == []
    after = {p: p.read_bytes() for p in (tmp_path / "lake").rglob("*") if p.is_file()}
    assert after == before  # nothing written, nothing deleted


def test_a_half_written_day_without_a_load_log_is_redone(tmp_path):
    root = tmp_path / "lake"
    write_day(root, D1, log=False)  # rows written, then the run stopped
    clean = FakeClean(root)
    go, loaded = runner(tmp_path, make_zips(tmp_path / "zips", D1), clean)

    [result] = go([D1])

    assert result.status == "done" and loaded == [D1] and clean.days == [D1]


def test_a_rerun_resumes_after_the_last_finished_day(tmp_path):
    root = tmp_path / "lake"
    zips = make_zips(tmp_path / "zips", D1, D2, D3)
    first = FakeClean(root, fail={D2})
    go, _ = runner(tmp_path, zips, first)
    assert [r.status for r in go([D1, D2, D3])] == ["done", "failed", "done"]

    second = FakeClean(root)
    go, loaded = runner(tmp_path, zips, second)
    assert [r.status for r in go([D1, D2, D3])] == ["skipped", "done", "skipped"]
    assert loaded == [D2] and second.days == [D2]


def test_a_failed_clean_keeps_the_raw_file_for_the_next_run(tmp_path):
    root = tmp_path / "lake"
    clean = FakeClean(root, fail={D1})
    go, _ = runner(tmp_path, make_zips(tmp_path / "zips", D1), clean)

    [result] = go([D1])

    assert result.status == "failed" and "exited 1" in result.error
    landing = Path(dma_history.day_paths(str(root), D1).landing)
    assert (landing / f"aisdk-{D1}.csv").is_file()
    assert dma_history.exit_code([result]) == load_dma.EXIT_FAILED


def test_an_unbalanced_load_log_fails_the_day_and_keeps_the_raw_file(tmp_path):
    root = tmp_path / "lake"
    clean = FakeClean(root, balanced=False)
    go, _ = runner(tmp_path, make_zips(tmp_path / "zips", D1), clean)

    [result] = go([D1])

    assert result.status == "failed" and "not balanced" in result.error
    assert Path(dma_history.day_paths(str(root), D1).landing).exists()


def test_a_clean_that_writes_no_load_log_fails_the_day(tmp_path):
    root = tmp_path / "lake"
    clean = FakeClean(root, log=False)
    go, _ = runner(tmp_path, make_zips(tmp_path / "zips", D1), clean)

    [result] = go([D1])

    assert result.status == "failed" and "no load log" in result.error
    assert Path(dma_history.day_paths(str(root), D1).landing).exists()


def test_a_day_not_published_yet_is_not_cleaned(tmp_path):
    root = tmp_path / "lake"
    clean = FakeClean(root)
    go, _ = runner(tmp_path, make_zips(tmp_path / "zips"), clean)  # no zip at all

    [result] = go([D1])

    assert result.status == "not_published" and clean.days == []
    assert dma_history.exit_code([result]) == load_dma.EXIT_NOT_PUBLISHED


def test_the_run_stops_after_max_failures_in_a_row(tmp_path):
    root = tmp_path / "lake"
    clean = FakeClean(root, fail={D1, D2, D3})
    go, loaded = runner(tmp_path, make_zips(tmp_path / "zips", D1, D2, D3), clean, max_failures=2)

    results = go([D1, D2, D3])

    assert [r.status for r in results] == ["failed", "failed"]
    assert loaded == [D1, D2]  # D3 was never downloaded


def test_paths_follow_clean_dma_history_layout():
    p = dma_history.day_paths("/lake", D1)
    assert p.landing == "/lake/landing/dma/day=2025-12-01"
    assert p.standardized == "/lake/standardized/ais_positions/source=dma_history/day=2025-12-01"
    assert p.quarantine == "/lake/quarantine/ais_positions/source=dma_history/day=2025-12-01"
    assert p.load_log == "/lake/standardized/_loads/source=dma_history/day=2025-12-01"


def test_clean_command_runs_clean_dma_history_box_in_local_mode():
    cmd = dma_history.clean_command(D1, master="local[4]", driver_memory="6g")
    assert cmd[0] == "/opt/spark/bin/spark-submit"
    assert cmd[cmd.index("--master") + 1] == "local[4]"
    assert cmd[cmd.index("--deploy-mode") + 1] == "client"  # school defaults say cluster
    assert cmd[cmd.index("--driver-memory") + 1] == "6g"
    assert "/opt/app/spark/jobs/clean_dma.py" in cmd
    assert cmd[-6:] == ["--from", "2025-12-01", "--to", "2025-12-01", "--box", "history"]


def test_arguments(monkeypatch):
    args = dma_history.parse_args(["--from", "2025-12-01", "--to", "2026-07-31"])
    assert (args.start, args.end, args.lake_root) == (date(2025, 12, 1), date(2026, 7, 31), "/lake")
    assert dma_history.parse_args(["--from", "2025-12-01"]).end == date(2025, 12, 1)
    with pytest.raises(SystemExit):
        dma_history.parse_args(["--from", "2025-12-02", "--to", "2025-12-01"])
    with pytest.raises(SystemExit):
        dma_history.parse_args(["--from", "2025-12-01", "--max-failures", "0"])
