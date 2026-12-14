"""Tests for the Day 2 sleeping-cell detector and config.yaml thresholds."""

from __future__ import annotations

import importlib.util
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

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
    known = set(SleepingCellThresholds.__dataclass_fields__)
    unknown = set(sleep_raw) - known
    if unknown:
        raise ValueError(f"{path}: unknown sleeping_cells keys: {sorted(unknown)}")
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
from pathlib import Path
def iter_readings(path: str | Path, vendor_by_cell=None):
    return iter(())
def load_cells(path: str | Path):
    return {}
def load_windows(path: str | Path):
    return {}
''',
    "dedupe.py": '''
from __future__ import annotations
def resolve_duplicates(readings):
    return {}
''',
    "ordering.py": '''
from __future__ import annotations
def build_series(clean):
    return {}
''',
    "traffic.py": '''
from __future__ import annotations
def compute_traffic(series):
    if not series:
        return []
    out = [0]
    for prev, cur in zip(series, series[1:]):
        out.append(cur.dl_bytes_total - prev.dl_bytes_total if cur.dl_bytes_total >= prev.dl_bytes_total else cur.dl_bytes_total)
    return out
''',
    "incidents.py": '''
from __future__ import annotations
def find_cell_runs(series, interval_minutes, min_consecutive, site_id=None):
    return []
def consolidate(runs):
    return []
''',
    "maintenance.py": '''
from __future__ import annotations
def classify(incident, windows_for_site):
    return incident
''',
}


@pytest.fixture(scope="session", autouse=True)
def _ensure_contract_modules(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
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

    stub_root = tmp_path_factory.mktemp("noc_sleeping_stubs")
    stub_pkg = stub_root / "noc"
    stub_pkg.mkdir(parents=True, exist_ok=True)
    for name in missing:
        (stub_pkg / f"{name}.py").write_text(STUB_MODULES[f"{name}.py"], encoding="utf-8")

    stub_str = str(stub_root)
    sys.path.append(stub_str)
    prev_pp = os.environ.get("PYTHONPATH")
    os.environ["PYTHONPATH"] = (
        f"{SRC_DIR}{os.pathsep}{stub_str}"
        if not prev_pp
        else f"{prev_pp}{os.pathsep}{stub_str}"
    )
    try:
        yield
    finally:
        if stub_str in sys.path:
            sys.path.remove(stub_str)
        if prev_pp is None:
            os.environ.pop("PYTHONPATH", None)
        else:
            os.environ["PYTHONPATH"] = prev_pp


def _make_series(
    cell_id: str,
    day1_start: datetime,
    n_intervals: int,
    day1_bytes: int,
    day1_rrc: int,
    day2_bytes_fn,
    day2_rrc_fn,
    day2_avail_fn=None,
    day2_prb_fn=None,
):
    from noc.models import Reading

    step = timedelta(minutes=5)
    readings = []
    traffic = []
    seq = 1
    cum = 0

    for i in range(n_intervals):
        ts = day1_start + i * step
        cum += day1_bytes
        readings.append(
            Reading(
                ingest_seq=seq,
                ts=ts,
                cell_id=cell_id,
                dl_bytes_total=cum,
                prb_util=25.0 if day1_bytes > 0 else 0.0,
                rrc_conn=day1_rrc,
                drop_calls=0,
                call_attempts=10,
                avail_sec=300,
            )
        )
        traffic.append(0 if i == 0 else day1_bytes)
        seq += 1

    day2_start = day1_start + timedelta(days=1)
    for i in range(n_intervals):
        ts = day2_start + i * step
        b = day2_bytes_fn(i)
        rrc = day2_rrc_fn(i)
        avail = day2_avail_fn(i) if day2_avail_fn else 300
        prb = day2_prb_fn(i) if day2_prb_fn else (1.5 if b == 0 else 25.0)
        cum += b
        readings.append(
            Reading(
                ingest_seq=seq,
                ts=ts,
                cell_id=cell_id,
                dl_bytes_total=cum,
                prb_util=prb,
                rrc_conn=rrc,
                drop_calls=0,
                call_attempts=10,
                avail_sec=avail,
            )
        )
        traffic.append(b)
        seq += 1

    return readings, traffic


def test_config_yaml_loads_cleanly() -> None:
    from noc.config import load_config

    cfg = load_config(REPO_ROOT / "config.yaml")
    assert cfg.sleeping_cells.min_intervals == 24
    assert cfg.sleeping_cells.prb_util_mean_max >= 2.0
    assert cfg.sleeping_cells.dl_bytes_per_hour_max <= 10_000_000


def test_detect_sleeping_cells_precision_and_exclusions() -> None:
    from noc.config import Config, SleepingCellThresholds
    from noc.models import Cell, Incident, Window
    from noc.sleeping import analyze_sleeping_cells, detect_sleeping_cells

    day1 = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    day2 = day1 + timedelta(days=1)
    n = 30
    cfg = Config(
        sleeping_cells=SleepingCellThresholds(
            prb_util_mean_max=3.0,
            dl_bytes_per_hour_max=1_000_000,
            min_intervals=24,
            max_drop_calls=0,
        )
    )

    cells = {
        # Site S1: C1 sleeps on Day 2, C2 & C3 are active siblings
        "S1-1": Cell("S1-1", "S1", "CL", "V", 1800, "active", None),
        "S1-2": Cell("S1-2", "S1", "CL", "V", 1800, "active", None),
        # Site S2: C1 is naturally quiet on BOTH Day 1 and Day 2 (decoy -> near miss)
        "S2-1": Cell("S2-1", "S2", "CL", "V", 1800, "active", None),
        "S2-2": Cell("S2-2", "S2", "CL", "V", 1800, "active", None),
        # Site S3: C1 is decommissioned -> excluded
        "S3-1": Cell("S3-1", "S3", "CL", "V", 1800, "decommissioned", day2),
        "S3-2": Cell("S3-2", "S3", "CL", "V", 1800, "active", None),
        # Site S4: C1 is inside a maintenance window -> excluded
        "S4-1": Cell("S4-1", "S4", "CL", "V", 1800, "active", None),
        "S4-2": Cell("S4-2", "S4", "CL", "V", 1800, "active", None),
        # Site S5: C1 has 0 traffic on Day 2, but sibling S5-2 is also 0 (site-wide quiet -> near miss)
        "S5-1": Cell("S5-1", "S5", "CL", "V", 1800, "active", None),
        "S5-2": Cell("S5-2", "S5", "CL", "V", 1800, "active", None),
        # Site S6: C1 is DOWN (avail_sec=0) -> excluded
        "S6-1": Cell("S6-1", "S6", "CL", "V", 1800, "active", None),
        "S6-2": Cell("S6-2", "S6", "CL", "V", 1800, "active", None),
    }

    series_by_cell = {}
    traffic_by_cell = {}

    busy_b = 200_000_000  # 200 MB / 5m = 2.4 GB/h
    for cid, d1_b, d1_rrc, d2_b_fn, d2_rrc_fn, d2_av_fn in [
        ("S1-1", busy_b, 40, lambda i: 0, lambda i: 0, None),
        ("S1-2", busy_b, 40, lambda i: busy_b, lambda i: 40, None),
        ("S2-1", 0, 0, lambda i: 0, lambda i: 0, None),
        ("S2-2", busy_b, 40, lambda i: busy_b, lambda i: 40, None),
        ("S3-1", busy_b, 40, lambda i: 0, lambda i: 0, None),
        ("S3-2", busy_b, 40, lambda i: busy_b, lambda i: 40, None),
        ("S4-1", busy_b, 40, lambda i: 0, lambda i: 0, None),
        ("S4-2", busy_b, 40, lambda i: busy_b, lambda i: 40, None),
        ("S5-1", busy_b, 40, lambda i: 0, lambda i: 0, None),
        ("S5-2", busy_b, 40, lambda i: 0, lambda i: 0, None),
        ("S6-1", busy_b, 40, lambda i: 0, lambda i: 0, lambda i: 0),
        ("S6-2", busy_b, 40, lambda i: busy_b, lambda i: 40, None),
    ]:
        s, tr = _make_series(cid, day1, n, d1_b, d1_rrc, d2_b_fn, d2_rrc_fn, d2_av_fn)
        series_by_cell[cid] = s
        traffic_by_cell[cid] = tr

    windows_by_site = {
        "S4": [
            Window(
                ticket="CHG-1",
                site_id="S4",
                activity="Maintenance",
                start=day2,
                end=day2 + n * timedelta(minutes=5),
            )
        ]
    }
    incidents = [
        Incident(
            incident_id="INC-0001",
            site_id="S6",
            cell_ids=("S6-1",),
            start=day2,
            end=day2 + n * timedelta(minutes=5),
            duration_min=n * 5,
            classification="UNPLANNED",
            n_cells=1,
        )
    ]

    near_misses: list[dict] = []
    found = detect_sleeping_cells(
        series_by_cell=series_by_cell,
        traffic_by_cell=traffic_by_cell,
        cells=cells,
        windows_by_site=windows_by_site,
        incidents=incidents,
        config=cfg,
        near_misses_out=near_misses,
    )

    assert [item["cell_id"] for item in found] == ["S1-1"]
    item = found[0]
    assert item["site_id"] == "S1"
    assert item["availability_pct"] == 100.0
    assert item["day1_traffic_bytes"] == (n - 1) * busy_b
    assert item["day2_traffic_bytes"] == 0
    assert item["time_range"] == "2026-12-08T04:00:00Z to 2026-12-08T06:30:00Z"
    assert "S1-1" in item["reason"]
    assert item["confidence"] >= 0.9

    near_ids = {nm["cell_id"] for nm in near_misses}
    assert near_ids == {"S2-1", "S5-1", "S5-2"}
    assert "S3-1" not in near_ids
    assert "S4-1" not in near_ids
    assert "S6-1" not in near_ids

    # Check analyze_sleeping_cells matches
    analysis = analyze_sleeping_cells(
        series_by_cell=series_by_cell,
        traffic_by_cell=traffic_by_cell,
        cells=cells,
        windows_by_site=windows_by_site,
        incidents=incidents,
        config=cfg,
    )
    assert analysis.sleeping_cells == found
    assert analysis.near_misses == near_misses
