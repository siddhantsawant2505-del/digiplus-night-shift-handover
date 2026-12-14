"""Tests for src/noc/evaluation.py."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Iterator

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

CONFIG_STUB = '''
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
'''


@pytest.fixture(scope="session", autouse=True)
def _ensure_config_module(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    if importlib.util.find_spec("noc.config") is not None:
        yield
        return
    stub_root = tmp_path_factory.mktemp("eval_stubs")
    stub_pkg = stub_root / "noc"
    stub_pkg.mkdir(parents=True, exist_ok=True)
    (stub_pkg / "config.py").write_text(CONFIG_STUB, encoding="utf-8")
    sys.path.append(str(stub_root))
    try:
        yield
    finally:
        if str(stub_root) in sys.path:
            sys.path.remove(str(stub_root))


def test_build_evaluation_and_baseline_snapshot(tmp_path: Path) -> None:
    from noc.evaluation import build_evaluation

    out_dir = tmp_path / "output"
    out_dir.mkdir()
    (out_dir / "clean_summary.json").write_text(
        json.dumps({"clean_readings": 272759}), encoding="utf-8"
    )
    (out_dir / "traffic_per_cell.json").write_text(
        json.dumps({"C1": 12_345_678_900, "C2": 5_000_000_000}), encoding="utf-8"
    )
    (out_dir / "incidents.json").write_text(
        json.dumps(
            [
                {"incident_id": "INC-0001", "classification": "UNPLANNED"},
                {"incident_id": "INC-0002", "classification": "PLANNED"},
                {"incident_id": "INC-0003", "classification": "UNPLANNED"},
            ]
        ),
        encoding="utf-8",
    )
    (out_dir / "prb_summary.json").write_text(
        json.dumps({"sum": 8417.5, "count": 200, "mean": 42.0875}), encoding="utf-8"
    )
    (out_dir / "sleeping_cells.json").write_text(
        json.dumps([{"cell_id": "C1"}, {"cell_id": "C9"}]), encoding="utf-8"
    )

    ev = build_evaluation(output_dir=out_dir, config_path=None)
    assert ev == {
        "A1": 272759,
        "A2": 17.35,
        "A3": 2,
        "A4": 42.09,
        "A5": "C1,C9",
        "A6": "PENDING",
        "A7": "PENDING",
    }

    written = json.loads((out_dir / "evaluation.json").read_text(encoding="utf-8"))
    assert written == ev

    baseline = json.loads((out_dir / "evaluation_baseline.json").read_text(encoding="utf-8"))
    assert baseline == {
        "A1": 272759,
        "A2": 17.35,
        "A3": 2,
        "A4": 42.09,
        "A5": "C1,C9",
    }

    # Later change updates evaluation.json, while evaluation_baseline.json preserves original snapshot.
    (out_dir / "sleeping_cells.json").write_text(
        json.dumps([{"cell_id": "C1"}]), encoding="utf-8"
    )
    ev2 = build_evaluation(output_dir=out_dir, config_path=None)
    assert ev2["A5"] == "C1"
    preserved_baseline = json.loads(
        (out_dir / "evaluation_baseline.json").read_text(encoding="utf-8")
    )
    assert preserved_baseline == baseline
