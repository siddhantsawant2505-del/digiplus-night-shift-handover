"""Tests for the streaming multiprocessing NOC pipeline, metrics, CLI, and benchmark."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Mapping

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


STUB_MODULES: dict[str, str] = {
    "models.py": '''
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime

@dataclass(frozen=True)
class Reading:
    ingest_seq: int
    ts: datetime
    cell_id: str
    dl_bytes_total: int
    prb_util: float | None
    rrc_conn: int
    drop_calls: int
    call_attempts: int
    avail_sec: int

@dataclass(frozen=True)
class Cell:
    cell_id: str
    site_id: str
    cluster: str
    vendor: str
    band_mhz: int
    status: str
    decommissioned_at: datetime | None

@dataclass(frozen=True)
class Window:
    ticket: str
    site_id: str
    activity: str
    start: datetime
    end: datetime

@dataclass
class Incident:
    incident_id: str
    site_id: str
    cell_ids: tuple[str, ...]
    start: datetime
    end: datetime
    duration_min: int
    classification: str
    n_cells: int
    evidence: list[dict] = field(default_factory=list)
    ticket: str | None = None
''',
    "config.py": '''
from __future__ import annotations
from dataclasses import dataclass
from pathlib import Path
import yaml

@dataclass(frozen=True)
class SleepingCellThresholds:
    prb_util_mean_max: float = 2.0
    dl_bytes_per_hour_max: int = 10_000_000
    min_intervals: int = 72
    max_drop_calls: int = 0

@dataclass(frozen=True)
class Config:
    interval_minutes: int = 5
    min_consecutive_down: int = 2
    workers: int = 4
    handover_ref: str = "NOC-5346"
    bytes_per_gb: int = 1_000_000_000
    sleeping_cells: SleepingCellThresholds = SleepingCellThresholds()

def load_config(path: str | Path = "config.yaml") -> Config:
    with open(path, "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}
    sleep_raw = raw.get("sleeping_cells") or {}
    defaults = SleepingCellThresholds()
    sleeping = SleepingCellThresholds(
        prb_util_mean_max=float(sleep_raw.get("prb_util_mean_max", defaults.prb_util_mean_max)),
        dl_bytes_per_hour_max=int(sleep_raw.get("dl_bytes_per_hour_max", defaults.dl_bytes_per_hour_max)),
        min_intervals=int(sleep_raw.get("min_intervals", defaults.min_intervals)),
        max_drop_calls=int(sleep_raw.get("max_drop_calls", defaults.max_drop_calls)),
    )
    top = Config()
    return Config(
        interval_minutes=int(raw.get("interval_minutes", top.interval_minutes)),
        min_consecutive_down=int(raw.get("min_consecutive_down", top.min_consecutive_down)),
        workers=int(raw.get("workers", top.workers)),
        handover_ref=str(raw.get("handover_ref", top.handover_ref)),
        bytes_per_gb=int(raw.get("bytes_per_gb", top.bytes_per_gb)),
        sleeping_cells=sleeping,
    )
''',
    "ingest.py": '''
from __future__ import annotations
import csv
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Mapping
from zoneinfo import ZoneInfo
from .models import Cell, Reading, Window

def _parse_utc(text: str) -> datetime:
    t = text.strip()
    if t.endswith("Z"):
        t = t[:-1] + "+00:00"
    return datetime.fromisoformat(t).astimezone(timezone.utc)

def _parse_ist(text: str) -> datetime:
    dt = datetime.fromisoformat(text.strip())
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo("Asia/Kolkata"))
    return dt.astimezone(timezone.utc)

def iter_readings(
    path: str | Path,
    vendor_by_cell: Mapping[str, str] | None = None,
) -> Iterator[Reading]:
    vendors = vendor_by_cell or {}
    with open(path, "r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            cell_id = row["cell_id"].strip()
            prb_raw = (row["prb_util"] or "").strip()
            if not prb_raw:
                prb_val: float | None = None
            else:
                prb_val = float(prb_raw)
                if vendors.get(cell_id) == "CHARLIE":
                    prb_val *= 100.0
            yield Reading(
                ingest_seq=int(row["ingest_seq"]),
                ts=_parse_utc(row["ts"]),
                cell_id=cell_id,
                dl_bytes_total=int(row["dl_bytes_total"]),
                prb_util=prb_val,
                rrc_conn=int(row["rrc_conn"]),
                drop_calls=int(row["drop_calls"]),
                call_attempts=int(row["call_attempts"]),
                avail_sec=int(row["avail_sec"]),
            )

def load_cells(path: str | Path) -> dict[str, Cell]:
    cells: dict[str, Cell] = {}
    with open(path, "r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            decomm = (row["decommissioned_at"] or "").strip()
            cid = row["cell_id"].strip()
            cells[cid] = Cell(
                cell_id=cid,
                site_id=row["site_id"].strip(),
                cluster=row["cluster"].strip(),
                vendor=row["vendor"].strip(),
                band_mhz=int(row["band_mhz"]),
                status=row["status"].strip(),
                decommissioned_at=_parse_utc(decomm) if decomm else None,
            )
    return cells

def load_windows(path: str | Path) -> dict[str, list[Window]]:
    windows: dict[str, list[Window]] = {}
    with open(path, "r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            sid = row["site_id"].strip()
            windows.setdefault(sid, []).append(
                Window(
                    ticket=row["ticket"].strip(),
                    site_id=sid,
                    activity=row["activity"].strip(),
                    start=_parse_ist(row["start_ist"]),
                    end=_parse_ist(row["end_ist"]),
                )
            )
    return windows
''',
    "dedupe.py": '''
from __future__ import annotations
from datetime import datetime
from typing import Iterable
from .models import Reading

def resolve_duplicates(readings: Iterable[Reading]) -> dict[tuple[str, datetime], Reading]:
    best: dict[tuple[str, datetime], Reading] = {}
    for reading in readings:
        key = (reading.cell_id, reading.ts)
        cur = best.get(key)
        if cur is None or int(reading.ingest_seq) > int(cur.ingest_seq):
            best[key] = reading
    return best
''',
    "ordering.py": '''
from __future__ import annotations
from typing import Iterable
from .models import Reading

def build_series(clean: Iterable[Reading]) -> dict[str, list[Reading]]:
    series: dict[str, list[Reading]] = {}
    for reading in clean:
        series.setdefault(reading.cell_id, []).append(reading)
    for readings in series.values():
        readings.sort(key=lambda r: r.ts)
    return series
''',
    "traffic.py": '''
from __future__ import annotations
from .models import Reading

def compute_traffic(series: list[Reading]) -> list[int]:
    if not series:
        return []
    out: list[int] = []
    prev: int | None = None
    for r in series:
        if r.avail_sec == 0:
            out.append(0)
            continue
        if prev is None:
            out.append(0)
        elif r.dl_bytes_total >= prev:
            out.append(r.dl_bytes_total - prev)
        else:
            out.append(r.dl_bytes_total)
        prev = r.dl_bytes_total
    return out
''',
    "incidents.py": '''
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Iterable
from .models import Cell, Incident, Reading

@dataclass(frozen=True)
class CellRun:
    cell_id: str
    start: datetime
    end: datetime
    intervals: int

def find_cell_runs(series: list[Reading], interval_minutes: int, min_consecutive: int, site_id: str | None = None) -> list[CellRun]:
    step = timedelta(minutes=interval_minutes)
    runs: list[CellRun] = []
    run_start: datetime | None = None
    prev_ts: datetime | None = None
    count = 0
    cell_id = series[0].cell_id if series else ""

    def _flush() -> None:
        nonlocal run_start, prev_ts, count
        if run_start is not None and prev_ts is not None and count >= min_consecutive:
            runs.append(CellRun(cell_id=cell_id, start=run_start, end=prev_ts + step, intervals=count))
        run_start = None
        prev_ts = None
        count = 0

    for r in series:
        if r.avail_sec == 0:
            if prev_ts is not None and r.ts - prev_ts == step:
                prev_ts = r.ts
                count += 1
            else:
                _flush()
                run_start = r.ts
                prev_ts = r.ts
                count = 1
        else:
            _flush()
    _flush()
    return runs

def consolidate(runs: Iterable[CellRun], cells: dict[str, Cell] | None = None) -> list[Incident]:
    grouped: dict[str, list[CellRun]] = {}
    for run in runs:
        site_id = cells[run.cell_id].site_id if (cells and run.cell_id in cells) else run.cell_id.split("_")[0]
        grouped.setdefault(site_id, []).append(run)

    incidents: list[Incident] = []
    idx = 0
    for site_id in sorted(grouped):
        site_runs = sorted(grouped[site_id], key=lambda r: (r.start, r.end, r.cell_id))
        cur_start: datetime | None = None
        cur_end: datetime | None = None
        cur_cells: set[str] = set()
        for run in site_runs:
            if cur_start is None:
                cur_start, cur_end, cur_cells = run.start, run.end, {run.cell_id}
            elif run.start < cur_end:
                cur_end = max(cur_end, run.end)
                cur_cells.add(run.cell_id)
            else:
                idx += 1
                sorted_cells = tuple(sorted(cur_cells))
                incidents.append(
                    Incident(
                        incident_id=f"INC-{idx:04d}",
                        site_id=site_id,
                        cell_ids=sorted_cells,
                        start=cur_start,
                        end=cur_end,
                        duration_min=int((cur_end - cur_start).total_seconds() // 60),
                        classification="UNPLANNED",
                        n_cells=len(sorted_cells),
                    )
                )
                cur_start, cur_end, cur_cells = run.start, run.end, {run.cell_id}
        if cur_start is not None and cur_end is not None:
            idx += 1
            sorted_cells = tuple(sorted(cur_cells))
            incidents.append(
                Incident(
                    incident_id=f"INC-{idx:04d}",
                    site_id=site_id,
                    cell_ids=sorted_cells,
                    start=cur_start,
                    end=cur_end,
                    duration_min=int((cur_end - cur_start).total_seconds() // 60),
                    classification="UNPLANNED",
                    n_cells=len(sorted_cells),
                )
            )
    return incidents
''',
    "maintenance.py": '''
from __future__ import annotations
from .models import Incident, Window

def classify(incident: Incident, windows_for_site: list[Window]) -> Incident:
    for w in windows_for_site:
        if w.start <= incident.start and incident.end <= w.end:
            return Incident(
                incident_id=incident.incident_id,
                site_id=incident.site_id,
                cell_ids=incident.cell_ids,
                start=incident.start,
                end=incident.end,
                duration_min=incident.duration_min,
                classification="PLANNED",
                n_cells=incident.n_cells,
                evidence=list(incident.evidence),
                ticket=w.ticket,
            )
    return incident
''',
}


@pytest.fixture(scope="session", autouse=True)
def _ensure_contract_modules(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    """Use real noc.* modules when merged; otherwise mount minimal local test stubs."""
    required = [
        "models",
        "config",
        "ingest",
        "dedupe",
        "ordering",
        "traffic",
        "incidents",
        "maintenance",
    ]
    missing = [name for name in required if importlib.util.find_spec(f"noc.{name}") is None]
    if not missing:
        yield
        return

    stub_root = tmp_path_factory.mktemp("noc_test_stubs")
    stub_pkg = stub_root / "noc"
    stub_pkg.mkdir(parents=True, exist_ok=True)
    for name in missing:
        (stub_pkg / f"{name}.py").write_text(STUB_MODULES[f"{name}.py"], encoding="utf-8")

    stub_str = str(stub_root)
    src_str = str(SRC_DIR)
    sys.path.append(stub_str)
    prev_pp = os.environ.get("PYTHONPATH")
    parts = [p for p in (prev_pp or "").split(os.pathsep) if p]
    for path_entry in (src_str, stub_str):
        if path_entry not in parts:
            parts.append(path_entry)
    os.environ["PYTHONPATH"] = os.pathsep.join(parts)

    try:
        yield
    finally:
        if stub_str in sys.path:
            sys.path.remove(stub_str)
        if prev_pp is None:
            os.environ.pop("PYTHONPATH", None)
        else:
            os.environ["PYTHONPATH"] = prev_pp


def _write_synthetic_dataset(base_dir: Path, min_sleeping_intervals: int = 8) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    config_path = base_dir / "config.yaml"
    config_path.write_text(
        "\n".join(
            [
                "interval_minutes: 5",
                "min_consecutive_down: 2",
                "workers: 4",
                "handover_ref: NOC-5346",
                "bytes_per_gb: 1000000000",
                "sleeping_cells:",
                "  prb_util_mean_max: 2.0",
                "  dl_bytes_per_hour_max: 10000000",
                f"  min_intervals: {min_sleeping_intervals}",
                "  max_drop_calls: 0",
            ]
        ),
        encoding="utf-8",
    )

    cells_path = base_dir / "cells.csv"
    cells_path.write_text(
        "\n".join(
            [
                "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at",
                "S1_C1,S1,C-A,Ericsson,1800,ACTIVE,",
                "S1_C2,S1,C-A,Ericsson,1800,ACTIVE,",
                "S2_C1,S2,C-B,Nokia,2100,ACTIVE,",
                "S3_SLEEP,S3,C-C,Nokia,1800,ACTIVE,",
                "S4_DECOMM,S4,C-D,Nokia,1800,DECOMMISSIONED,2026-12-06T00:00:00Z",
            ]
        ),
        encoding="utf-8",
    )

    # Maintenance window for S1 covering 00:05Z..00:25Z -> 05:35..05:55 IST
    maint_path = base_dir / "maintenance.csv"
    maint_path.write_text(
        "\n".join(
            [
                "ticket,site_id,activity,start_ist,end_ist",
                "CHG-1001,S1,RRU swap,2026-12-07T05:35:00+05:30,2026-12-07T05:55:00+05:30",
            ]
        ),
        encoding="utf-8",
    )

    start = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
    rows: list[str] = [
        "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec"
    ]
    seq = 1

    def add_row(
        ts: datetime,
        cell_id: str,
        dl_bytes: int,
        prb: float | None,
        avail: int,
        drop_calls: int = 0,
        custom_seq: int | None = None,
    ) -> None:
        nonlocal seq
        use_seq = seq if custom_seq is None else custom_seq
        seq += 1
        prb_str = "" if prb is None else str(prb)
        ts_str = ts.isoformat().replace("+00:00", "Z")
        rows.append(
            f"{use_seq},{ts_str},{cell_id},{dl_bytes},{prb_str},10,{drop_calls},20,{avail}"
        )

    # S1_C1: up -> 3 down intervals (00:05..00:20Z) -> up, plus duplicate (seq 9 vs 20) & counter reset
    add_row(start, "S1_C1", 1_000_000, 40.0, 300, custom_seq=9)
    add_row(start, "S1_C1", 1_000_000, 42.0, 300, custom_seq=20)
    add_row(start + timedelta(minutes=5), "S1_C1", 1_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=10), "S1_C1", 1_000_000, None, 0)
    add_row(start + timedelta(minutes=15), "S1_C1", 1_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=25), "S1_C1", 500_000, 50.0, 150)  # partial + counter reset
    # Late row arriving after 00:25Z for 00:20Z
    add_row(start + timedelta(minutes=20), "S1_C1", 1_200_000, 20.0, 300)

    # S1_C2: overlapping down run 00:10..00:20Z (should merge with S1_C1 -> PLANNED CHG-1001)
    add_row(start, "S1_C2", 2_000_000, 30.0, 300)
    add_row(start + timedelta(minutes=10), "S1_C2", 2_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=15), "S1_C2", 2_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=20), "S1_C2", 3_000_000, 35.0, 300)

    # S2_C1: down at 00:05, missing at 00:10 (breaks run!), down at 00:15 & 00:20 -> UNPLANNED
    add_row(start, "S2_C1", 5_000_000, 10.0, 300)
    add_row(start + timedelta(minutes=5), "S2_C1", 5_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=15), "S2_C1", 5_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=20), "S2_C1", 5_000_000, 0.0, 0)
    add_row(start + timedelta(minutes=25), "S2_C1", 9_000_000, None, 300)

    # S3_SLEEP: 8 available intervals, low PRB (0.5), tiny traffic, 0 drops -> sleeping cell!
    for i in range(min_sleeping_intervals):
        add_row(start + timedelta(minutes=5 * i), "S3_SLEEP", 1000 + i * 100, 0.5, 300, drop_calls=0)

    # S4_DECOMM: same pattern but decommissioned -> must NOT appear in sleeping_cells
    for i in range(min_sleeping_intervals):
        add_row(start + timedelta(minutes=5 * i), "S4_DECOMM", 1000 + i * 100, 0.5, 300, drop_calls=0)

    kpi_path = base_dir / "kpi_5min.csv"
    kpi_path.write_text("\n".join(rows) + "\n", encoding="utf-8")

    return {
        "kpi": kpi_path,
        "cells": cells_path,
        "maintenance": maint_path,
        "config": config_path,
    }


def test_route_worker_uses_deterministic_crc32() -> None:
    from noc.pipeline import route_worker

    for cell_id in ["C001", "S1_C1", "S2_C1", "S3_SLEEP", "CELL-XYZ-999"]:
        for workers in (1, 4, 8):
            expected = zlib.crc32(cell_id.encode("utf-8")) % workers
            assert route_worker(cell_id, workers) == expected


def test_one_and_four_workers_identical_outputs(tmp_path: Path) -> None:
    from noc.pipeline import run_pipeline

    paths = _write_synthetic_dataset(tmp_path / "raw")
    out_1 = tmp_path / "out_1"
    out_4 = tmp_path / "out_4"

    res_1 = run_pipeline(
        kpi_path=paths["kpi"],
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_1,
        config_path=paths["config"],
        workers=1,
        batch_size=3,
        queue_maxsize=4,
    )
    res_4 = run_pipeline(
        kpi_path=paths["kpi"],
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_4,
        config_path=paths["config"],
        workers=4,
        batch_size=3,
        queue_maxsize=4,
    )

    deterministic_files = [
        "traffic_per_cell.json",
        "prb_summary.json",
        "status_matrix.json",
        "incidents.json",
        "sleeping_cells.json",
    ]
    for filename in deterministic_files:
        data_1 = json.loads((out_1 / filename).read_text(encoding="utf-8"))
        data_4 = json.loads((out_4 / filename).read_text(encoding="utf-8"))
        assert data_1 == data_4, f"{filename} differed between 1 and 4 workers"

    summary_1 = json.loads((out_1 / "clean_summary.json").read_text(encoding="utf-8"))
    summary_4 = json.loads((out_4 / "clean_summary.json").read_text(encoding="utf-8"))
    for key in ("rows_read", "clean_readings", "duplicates_removed", "late_rows", "missing_prb_readings"):
        assert summary_1[key] == summary_4[key]
    assert summary_1["duplicates_removed"] == 1
    assert summary_1["late_rows"] == 1
    assert summary_1["missing_prb_readings"] == 2
    assert summary_1["dedupe_seconds"] >= 0.0
    assert summary_4["dedupe_seconds"] >= 0.0

    # Verify status matrix properties: 576 chars of U/D/M/P
    status_matrix = json.loads((out_4 / "status_matrix.json").read_text(encoding="utf-8"))
    assert len(status_matrix["S1_C1"]) == 576
    assert status_matrix["S1_C1"][:7] == "UDDDUPM"
    assert status_matrix["S2_C1"][:6] == "UDMDDU"

    # Verify PRB summary ignores None (never treats None as 0)
    prb_4 = json.loads((out_4 / "prb_summary.json").read_text(encoding="utf-8"))
    assert prb_4["count"] == summary_4["clean_readings"] - summary_4["missing_prb_readings"]

    # Verify incidents (1 PLANNED on S1, 1 UNPLANNED on S2)
    incidents = json.loads((out_4 / "incidents.json").read_text(encoding="utf-8"))
    assert len(incidents) == 2
    by_site = {inc["site_id"]: inc for inc in incidents}
    assert by_site["S1"]["classification"] == "PLANNED"
    assert by_site["S1"]["ticket"] == "CHG-1001"
    assert by_site["S2"]["classification"] == "UNPLANNED"
    assert by_site["S2"]["ticket"] is None

    # Verify sleeping cells (S3_SLEEP only; S4_DECOMM excluded)
    sleeping = json.loads((out_4 / "sleeping_cells.json").read_text(encoding="utf-8"))
    assert [item["cell_id"] for item in sleeping] == ["S3_SLEEP"]

    # Verify evaluation.json contract
    eval_1 = json.loads((out_1 / "evaluation.json").read_text(encoding="utf-8"))
    eval_4 = json.loads((out_4 / "evaluation.json").read_text(encoding="utf-8"))
    assert eval_4["A6"] == "PENDING"
    assert eval_4["A7"] == "PENDING"
    assert eval_4["A2"] == eval_1["A2"]
    assert eval_4["A3"] == eval_1["A3"]
    assert eval_4["A4"] == eval_1["A4"]
    assert eval_4["A5"] == eval_1["A5"]
    assert res_1.total_traffic_gb == pytest.approx(res_4.total_traffic_gb)


def test_benchmark_writes_benchmark_json(tmp_path: Path) -> None:
    from noc.benchmark import run_benchmark

    paths = _write_synthetic_dataset(tmp_path / "raw")
    out_dir = tmp_path / "bench_out"
    records = run_benchmark(
        kpi_path=paths["kpi"],
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_dir,
        config_path=paths["config"],
        worker_counts=(1, 4),
    )

    assert len(records) == 2
    assert [r["workers"] for r in records] == [1, 4]
    for rec in records:
        assert rec["rows"] > 0
        assert rec["seconds"] > 0
        assert rec["rows_per_sec"] > 0
        assert rec["env"]["cpu_count"] is not None
        assert rec["env"]["python_version"]
        assert rec["env"]["os"]

    written = json.loads((out_dir / "benchmark.json").read_text(encoding="utf-8"))
    assert written == records


def test_cli_run_pipeline(tmp_path: Path) -> None:
    paths = _write_synthetic_dataset(tmp_path / "raw")
    out_dir = tmp_path / "cli_out"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "run_pipeline.py"),
            "--workers",
            "4",
            "--kpi",
            str(paths["kpi"]),
            "--cells",
            str(paths["cells"]),
            "--maintenance",
            str(paths["maintenance"]),
            "--config",
            str(paths["config"]),
            "--output-dir",
            str(out_dir),
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    for filename in (
        "clean_summary.json",
        "traffic_per_cell.json",
        "prb_summary.json",
        "status_matrix.json",
        "incidents.json",
        "sleeping_cells.json",
        "evaluation.json",
    ):
        assert (out_dir / filename).is_file()


def test_empty_kpi_csv(tmp_path: Path) -> None:
    from noc.pipeline import run_pipeline

    paths = _write_synthetic_dataset(tmp_path / "raw")
    empty_kpi = tmp_path / "raw" / "empty.csv"
    empty_kpi.write_text(
        "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n",
        encoding="utf-8",
    )
    out_dir = tmp_path / "empty_out"
    res = run_pipeline(
        kpi_path=empty_kpi,
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_dir,
        config_path=paths["config"],
        workers=2,
    )
    assert res.clean_summary["rows_read"] == 0
    assert res.clean_summary["clean_readings"] == 0
    assert res.prb_summary == {"sum": 0.0, "count": 0, "mean": 0.0}
    assert res.traffic_per_cell == {}
    assert res.status_matrix == {}
    assert res.incidents == []
    assert res.sleeping_cells == []


def test_charlie_prb_normalisation_at_ingest_and_pipeline(tmp_path: Path) -> None:
    from noc.ingest import iter_readings
    from noc.pipeline import run_pipeline

    cells_path = tmp_path / "cells.csv"
    cells_path.write_text(
        "\n".join(
            [
                "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at",
                "C_CHARLIE,S1,CL,CHARLIE,700,active,",
                "C_ALPHA,S1,CL,ALPHA,1800,active,",
            ]
        ),
        encoding="utf-8",
    )
    kpi_path = tmp_path / "kpi.csv"
    kpi_path.write_text(
        "\n".join(
            [
                "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec",
                "1,2026-12-07T00:00:00Z,C_CHARLIE,1000,0.5,5,0,10,300",
                "2,2026-12-07T00:05:00Z,C_ALPHA,1000,0.5,5,0,10,300",
                "3,2026-12-07T00:10:00Z,C_CHARLIE,1000,,5,0,10,300",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    readings = list(iter_readings(kpi_path, {"C_CHARLIE": "CHARLIE", "C_ALPHA": "ALPHA"}))
    assert readings[0].prb_util == pytest.approx(50.0)
    assert readings[1].prb_util == pytest.approx(0.5)
    assert readings[2].prb_util is None

    res = run_pipeline(
        kpi_path=kpi_path,
        cells_path=cells_path,
        maintenance_path=None,
        output_dir=tmp_path / "out",
        config_path=None,
        workers=2,
    )
    assert res.prb_summary["count"] == 2
    assert res.prb_summary["sum"] == pytest.approx(50.5)
    assert res.prb_summary["mean"] == pytest.approx(25.25)


def test_incremental_late_matches_full_recompute_and_1_vs_4_workers(tmp_path: Path) -> None:
    import shutil

    from noc.evaluation import build_evaluation as eval_build
    from noc.pipeline import run_pipeline

    paths = _write_synthetic_dataset(tmp_path / "raw")
    config_text = paths["config"].read_text(encoding="utf-8") + (
        "\nrules:\n  baseline:\n    min_consecutive_down: 2\n  change_request:\n    min_consecutive_down: 3\n"
    )
    paths["config"].write_text(config_text, encoding="utf-8")

    # Late rows:
    # 1) S2_C1 at 00:10Z (avail_sec=0) fills gap joining 00:05, 00:15, 00:20 into a 4-interval run (>= 3).
    # 2) S2_C1 at 00:25Z with HIGHER ingest_seq replaces reading and increases traffic to 10_000_000.
    # 3) S1_C1 at 00:00Z with LOWER ingest_seq=5 (baseline seq=20) must be discarded by R1.
    late_path = tmp_path / "raw" / "kpi_late.csv"
    late_rows = [
        "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec",
        "100,2026-12-07T00:10:00Z,S2_C1,5000000,0.0,10,0,20,0",
        "101,2026-12-07T00:25:00Z,S2_C1,10000000,25.0,10,0,20,300",
        "5,2026-12-07T00:00:00Z,S1_C1,999999999,99.0,10,0,20,300",
    ]
    late_path.write_text("\n".join(late_rows) + "\n", encoding="utf-8")

    # Run baseline into out_base, initialize baseline evaluation snapshot, then clone for 1 vs 4 workers.
    out_1 = tmp_path / "out_inc_1"
    run_pipeline(
        kpi_path=paths["kpi"],
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_1,
        config_path=paths["config"],
        workers=4,
    )
    assert (out_1 / "state" / "clean_series.json").is_file()
    assert (out_1 / "state" / "traffic_by_cell.json").is_file()
    assert (out_1 / "state" / "down_runs.json").is_file()
    assert (out_1 / "incidents_baseline.json").is_file()
    baseline_ev = eval_build(output_dir=out_1, config_path=paths["config"])
    assert baseline_ev["A3"] == 1
    assert baseline_ev["A6"] == "PENDING"

    out_4 = tmp_path / "out_inc_4"
    shutil.copytree(out_1, out_4)

    baseline_inc_bytes = (out_4 / "incidents_baseline.json").read_bytes()

    # Run incremental --late with 1 worker and 4 workers.
    res_inc_1 = run_pipeline(
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_1,
        config_path=paths["config"],
        workers=1,
        late_path=late_path,
    )
    res_inc_4 = run_pipeline(
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_4,
        config_path=paths["config"],
        workers=4,
        late_path=late_path,
    )

    # Full recompute from combined baseline + late CSV using min_consecutive_down=3.
    combined_path = tmp_path / "raw" / "kpi_combined.csv"
    base_lines = paths["kpi"].read_text(encoding="utf-8").splitlines()
    combined_path.write_text(
        "\n".join(base_lines + late_rows[1:]) + "\n", encoding="utf-8"
    )
    out_full = tmp_path / "out_full"
    run_pipeline(
        kpi_path=combined_path,
        cells_path=paths["cells"],
        maintenance_path=paths["maintenance"],
        output_dir=out_full,
        config_path=paths["config"],
        workers=4,
        min_consecutive_down=3,
    )

    for filename in (
        "traffic_per_cell.json",
        "prb_summary.json",
        "status_matrix.json",
        "incidents.json",
    ):
        d1 = json.loads((out_1 / filename).read_text(encoding="utf-8"))
        d4 = json.loads((out_4 / filename).read_text(encoding="utf-8"))
        df = json.loads((out_full / filename).read_text(encoding="utf-8"))
        assert d1 == d4, f"{filename} differed between 1-worker and 4-worker late runs"
        assert d4 == df, f"{filename} incremental differed from full recompute"

    cs_1 = json.loads((out_1 / "clean_summary.json").read_text(encoding="utf-8"))
    cs_4 = json.loads((out_4 / "clean_summary.json").read_text(encoding="utf-8"))
    cs_full = json.loads((out_full / "clean_summary.json").read_text(encoding="utf-8"))
    for key in ("rows_read", "clean_readings", "duplicates_removed", "missing_prb_readings"):
        assert cs_1[key] == cs_4[key] == cs_full[key]

    # Baseline copies and A3 baseline remain unchanged.
    assert (out_4 / "incidents_baseline.json").read_bytes() == baseline_inc_bytes
    ev_after = json.loads((out_4 / "evaluation.json").read_text(encoding="utf-8"))
    ev_base_after = json.loads((out_4 / "evaluation_baseline.json").read_text(encoding="utf-8"))
    assert ev_base_after["A3"] == 1
    assert ev_after["A3"] == 1
    assert ev_after["A6"] == round(res_inc_4.total_traffic_gb, 2)
    assert ev_after["A7"] == 1
    assert res_inc_1.total_traffic_gb == pytest.approx(res_inc_4.total_traffic_gb)


def test_real_dataset_incremental_late_matches_full_recompute(tmp_path: Path) -> None:
    real_kpi = REPO_ROOT / "data" / "raw" / "kpi_5min.csv"
    real_late = REPO_ROOT / "data" / "raw" / "kpi_late.csv"
    real_cells = REPO_ROOT / "data" / "raw" / "cells.csv"
    real_maint = REPO_ROOT / "data" / "raw" / "maintenance.csv"
    real_cfg = REPO_ROOT / "config.yaml"
    if not (real_kpi.is_file() and real_late.is_file()):
        pytest.skip("Real dataset files not available.")

    from noc.evaluation import build_evaluation as eval_build
    from noc.pipeline import run_pipeline

    out_inc = tmp_path / "inc"
    run_pipeline(
        kpi_path=real_kpi,
        cells_path=real_cells,
        maintenance_path=real_maint,
        output_dir=out_inc,
        config_path=real_cfg,
        workers=4,
    )
    eval_build(output_dir=out_inc, config_path=real_cfg)

    res_inc = run_pipeline(
        cells_path=real_cells,
        maintenance_path=real_maint,
        output_dir=out_inc,
        config_path=real_cfg,
        workers=4,
        late_path=real_late,
    )

    combined = tmp_path / "combined.csv"
    with open(combined, "w", encoding="utf-8") as out_h:
        with open(real_kpi, "r", encoding="utf-8") as base_h:
            for line in base_h:
                out_h.write(line)
        with open(real_late, "r", encoding="utf-8") as late_h:
            next(late_h)
            for line in late_h:
                out_h.write(line)

    out_full = tmp_path / "full"
    run_pipeline(
        kpi_path=combined,
        cells_path=real_cells,
        maintenance_path=real_maint,
        output_dir=out_full,
        config_path=real_cfg,
        workers=4,
        min_consecutive_down=3,
    )

    for filename in (
        "traffic_per_cell.json",
        "prb_summary.json",
        "status_matrix.json",
        "incidents.json",
    ):
        assert json.loads((out_inc / filename).read_text(encoding="utf-8")) == json.loads(
            (out_full / filename).read_text(encoding="utf-8")
        ), f"Real {filename} incremental differed from full recompute"

    assert res_inc.clean_summary["clean_readings"] == 272828
    ev = json.loads((out_inc / "evaluation.json").read_text(encoding="utf-8"))
    assert ev["A3"] == 17
    assert ev["A6"] == 74755.5
    assert ev["A7"] == 13
    incs = json.loads((out_inc / "incidents.json").read_text(encoding="utf-8"))
    mh9272 = [i for i in incs if i["site_id"] == "MH9272"]
    assert len(mh9272) == 1
    assert mh9272[0]["start"] == "2026-12-08T12:25:00Z"
    assert mh9272[0]["end"] == "2026-12-08T13:00:00Z"

