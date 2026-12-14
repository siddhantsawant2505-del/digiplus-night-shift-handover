"""Tests for the FastAPI NOC API, central handover_ref middleware, and static hosting."""

from __future__ import annotations

import importlib
import importlib.util
import json
import os
import sys
from pathlib import Path
from typing import Iterator

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

STUB_FILES: dict[str, str] = {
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
    prb_util_mean_max: float = 3.0
    dl_bytes_per_hour_max: int = 1_000_000
    min_intervals: int = 24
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

def iter_readings(path: str | Path, vendor_by_cell: Mapping[str, str] | None = None) -> Iterator[Reading]:
    vendors = vendor_by_cell or {}
    with open(path, "r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            cid = row["cell_id"].strip()
            prb_raw = (row["prb_util"] or "").strip()
            prb_val = None if not prb_raw else (float(prb_raw) * 100.0 if vendors.get(cid) == "CHARLIE" else float(prb_raw))
            yield Reading(
                ingest_seq=int(row["ingest_seq"]),
                ts=_parse_utc(row["ts"]),
                cell_id=cid,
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
}


@pytest.fixture(scope="session", autouse=True)
def _ensure_api_dependencies(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    missing = [
        name for name in ("models", "config", "ingest")
        if importlib.util.find_spec(f"noc.{name}") is None
    ]
    if not missing:
        yield
        return

    stub_root = tmp_path_factory.mktemp("api_stubs")
    stub_pkg = stub_root / "noc"
    stub_pkg.mkdir(parents=True, exist_ok=True)
    for name in missing:
        (stub_pkg / f"{name}.py").write_text(STUB_FILES[f"{name}.py"], encoding="utf-8")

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


def _seed_fixture(tmp_path: Path):
    out_dir = tmp_path / "output"
    out_dir.mkdir()
    (out_dir / "clean_summary.json").write_text(
        json.dumps({"rows_read": 100, "clean_readings": 95, "duplicates_removed": 5}),
        encoding="utf-8",
    )
    (out_dir / "prb_summary.json").write_text(
        json.dumps({"sum": 4000.0, "count": 95, "mean": 42.1052}),
        encoding="utf-8",
    )
    (out_dir / "traffic_per_cell.json").write_text(
        json.dumps({"S1-1": 2_000_000_000, "S1-2": 3_000_000_000}),
        encoding="utf-8",
    )
    (out_dir / "status_matrix.json").write_text(
        json.dumps({"S1-1": "U" * 576, "S1-2": "U" * 576}),
        encoding="utf-8",
    )
    (out_dir / "incidents.json").write_text(
        json.dumps(
            [
                {
                    "incident_id": "INC-0001",
                    "site_id": "S1",
                    "cell_ids": ["S1-1"],
                    "start": "2026-12-07T01:00:00Z",
                    "end": "2026-12-07T01:15:00Z",
                    "duration_min": 15,
                    "classification": "UNPLANNED",
                    "n_cells": 1,
                    "evidence": [],
                    "ticket": None,
                }
            ]
        ),
        encoding="utf-8",
    )
    (out_dir / "sleeping_cells.json").write_text(
        json.dumps([{"cell_id": "S1-2", "site_id": "S1", "reasons": ["zero traffic"], "evidence": {}}]),
        encoding="utf-8",
    )
    (out_dir / "evaluation.json").write_text(
        json.dumps({"A1": 95, "A2": 5.0, "A3": 1, "A4": 42.11, "A5": "S1-2", "A6": "PENDING", "A7": "PENDING"}),
        encoding="utf-8",
    )
    (out_dir / "evaluation_baseline.json").write_text(
        json.dumps({"A1": 95, "A2": 5.0, "A3": 1, "A4": 42.11, "A5": "S1-2"}),
        encoding="utf-8",
    )
    (out_dir / "benchmark.json").write_text(
        json.dumps([{"workers": 1, "rows": 100, "seconds": 0.1, "rows_per_sec": 1000.0, "env": {}}]),
        encoding="utf-8",
    )

    cells_path = tmp_path / "cells.csv"
    cells_path.write_text(
        "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
        "S1-1,S1,CL-1,ALPHA,1800,active,\n"
        "S1-2,S1,CL-1,CHARLIE,700,active,\n",
        encoding="utf-8",
    )

    web_dir = tmp_path / "web"
    web_dir.mkdir()
    (web_dir / "index.html").write_text("<html><body>NOC Dashboard</body></html>", encoding="utf-8")

    return out_dir, cells_path, web_dir


def test_every_api_route_and_errors_carry_handover_ref(tmp_path: Path) -> None:
    from noc.api import create_app

    out_dir, cells_path, web_dir = _seed_fixture(tmp_path)
    app = create_app(
        output_dir=out_dir,
        cells_path=cells_path,
        web_dir=web_dir,
        config_path=REPO_ROOT / "config.yaml",
    )
    client = TestClient(app)

    expected_routes = {
        "/api/summary",
        "/api/incidents",
        "/api/incidents/{id}",
        "/api/traffic",
        "/api/cells",
        "/api/cells/{cell_id}",
        "/api/timeline",
        "/api/sleeping-cells",
        "/api/evaluation",
        "/api/benchmark",
    }
    seen_paths = set()
    for route in app.routes:
        path = getattr(route, "path", None)
        if not path or path in {"/docs", "/docs/oauth2-redirect", "/redoc"} or path == "/":
            continue
        if isinstance(route, APIRoute) or path == "/openapi.json":
            seen_paths.add(path)
            if path == "/api/{rest:path}":
                resp = client.get("/api/does-not-exist")
                assert resp.status_code == 404
            else:
                url = path.replace("{id}", "INC-0001").replace("{cell_id}", "S1-1")
                resp = client.get(url)
                assert resp.status_code == 200, f"{url} returned {resp.status_code}: {resp.text}"

            body = resp.json()
            assert isinstance(body, dict), f"{path} did not return a JSON object"
            assert body.get("handover_ref") == "NOC-5346", f"Missing handover_ref on {path}"

    assert expected_routes.issubset(seen_paths)

    # Explicit 404 checks
    for missing_url in ("/api/incidents/NO-SUCH-INC", "/api/cells/NO-SUCH-CELL", "/api/timeline?cell_id=NOPE"):
        resp_404 = client.get(missing_url)
        assert resp_404.status_code == 404
        assert resp_404.json()["handover_ref"] == "NOC-5346"

    # Explicit 422 validation error checks
    for bad_url in ("/api/incidents?limit=notanint", "/api/incidents?classification=BOGUS", "/api/traffic?limit=0"):
        resp_422 = client.get(bad_url)
        assert resp_422.status_code == 422
        assert resp_422.json()["handover_ref"] == "NOC-5346"

    # Static web/ serving
    static_resp = client.get("/")
    assert static_resp.status_code == 200
    assert "NOC Dashboard" in static_resp.text


def test_unhandled_exception_carries_handover_ref(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api_app = importlib.import_module("noc.api.app")

    out_dir, cells_path, web_dir = _seed_fixture(tmp_path)
    app = api_app.create_app(
        output_dir=out_dir,
        cells_path=cells_path,
        web_dir=web_dir,
        config_path=REPO_ROOT / "config.yaml",
    )

    def _raise(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(api_app, "_read_json", _raise)
    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get("/api/summary")
    assert resp.status_code == 500
    assert resp.json()["handover_ref"] == "NOC-5346"
