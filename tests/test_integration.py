"""End-to-end integration tests on the real NOC dataset."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from noc.api.app import create_app  # noqa: E402
from noc.config import load_config  # noqa: E402
from noc.evaluation import build_evaluation  # noqa: E402
from noc.pipeline import run_pipeline  # noqa: E402
from noc.sleeping import run_sleeping_detection  # noqa: E402

RAW_DIR = REPO_ROOT / "data" / "raw"
KPI_PATH = RAW_DIR / "kpi_5min.csv"
CELLS_PATH = RAW_DIR / "cells.csv"
MAINT_PATH = RAW_DIR / "maintenance.csv"
CONFIG_PATH = REPO_ROOT / "config.yaml"

HAS_REAL_DATA = KPI_PATH.is_file() and CELLS_PATH.is_file() and MAINT_PATH.is_file()
pytestmark = pytest.mark.skipif(
    not HAS_REAL_DATA,
    reason="Real dataset files in data/raw/ are required for end-to-end integration tests.",
)


def _load_json(path: Path) -> object:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def test_real_dataset_1_vs_4_workers_and_evaluation_match(tmp_path: Path) -> None:
    """1-worker and 4-worker pipelines match identically and evaluation A1..A5 match outputs."""
    out_1 = tmp_path / "out_1"
    out_4 = tmp_path / "out_4"

    run_pipeline(
        kpi_path=KPI_PATH,
        cells_path=CELLS_PATH,
        maintenance_path=MAINT_PATH,
        output_dir=out_1,
        config_path=CONFIG_PATH,
        workers=1,
    )
    run_pipeline(
        kpi_path=KPI_PATH,
        cells_path=CELLS_PATH,
        maintenance_path=MAINT_PATH,
        output_dir=out_4,
        config_path=CONFIG_PATH,
        workers=4,
    )

    for filename in (
        "traffic_per_cell.json",
        "prb_summary.json",
        "status_matrix.json",
        "incidents.json",
    ):
        assert _load_json(out_1 / filename) == _load_json(
            out_4 / filename
        ), f"{filename} differed between 1-worker and 4-worker runs"

    summary_1 = _load_json(out_1 / "clean_summary.json")
    summary_4 = _load_json(out_4 / "clean_summary.json")
    assert isinstance(summary_1, dict) and isinstance(summary_4, dict)
    for key in (
        "rows_read",
        "clean_readings",
        "duplicates_removed",
        "late_rows",
        "missing_prb_readings",
    ):
        assert summary_1[key] == summary_4[key]

    assert summary_4["rows_read"] == 278313
    assert summary_4["clean_readings"] == 272759
    assert summary_4["duplicates_removed"] == 5554

    sleeping_1 = run_sleeping_detection(
        kpi_path=KPI_PATH,
        cells_path=CELLS_PATH,
        maintenance_path=MAINT_PATH,
        output_path=out_1 / "sleeping_cells.json",
        config_path=CONFIG_PATH,
    )
    sleeping_4 = run_sleeping_detection(
        kpi_path=KPI_PATH,
        cells_path=CELLS_PATH,
        maintenance_path=MAINT_PATH,
        output_path=out_4 / "sleeping_cells.json",
        config_path=CONFIG_PATH,
    )
    assert sleeping_1.sleeping_cells == sleeping_4.sleeping_cells

    eval_1 = build_evaluation(output_dir=out_1, config_path=CONFIG_PATH, overwrite_baseline=True)
    eval_4 = build_evaluation(output_dir=out_4, config_path=CONFIG_PATH, overwrite_baseline=True)
    assert eval_1 == eval_4

    config = load_config(CONFIG_PATH)
    traffic = _load_json(out_4 / "traffic_per_cell.json")
    prb = _load_json(out_4 / "prb_summary.json")
    incidents = _load_json(out_4 / "incidents.json")
    sleeping_json = _load_json(out_4 / "sleeping_cells.json")
    assert isinstance(traffic, dict)
    assert isinstance(prb, dict)
    assert isinstance(incidents, list)
    assert isinstance(sleeping_json, list)

    expected_a2 = round(sum(int(v) for v in traffic.values()) / float(config.bytes_per_gb), 2)
    expected_a3 = sum(1 for inc in incidents if inc.get("classification") == "UNPLANNED")
    expected_a4 = round(float(prb["mean"]), 2)
    expected_a5 = ",".join(item["cell_id"] for item in sleeping_json)

    assert eval_4["A1"] == summary_4["clean_readings"] == 272759
    assert eval_4["A2"] == expected_a2 == 74753.0
    assert eval_4["A3"] == expected_a3 == 17
    assert eval_4["A4"] == expected_a4 == 42.09
    assert eval_4["A5"] == expected_a5 == "MH4695-1,MH4799-1,MH5483-3,MH5558-1,MH9234-1,MH9451-3"
    assert eval_4["A6"] == "PENDING"
    assert eval_4["A7"] == "PENDING"

    baseline = _load_json(out_4 / "evaluation_baseline.json")
    assert baseline == {k: eval_4[k] for k in ("A1", "A2", "A3", "A4", "A5")}


def test_api_serves_real_outputs_and_handover_ref() -> None:
    """FastAPI serves real data/output/ JSON files and injects handover_ref on every response."""
    output_dir = REPO_ROOT / "data" / "output"
    if not (output_dir / "evaluation.json").is_file():
        pytest.skip("data/output/evaluation.json not generated yet.")

    app = create_app(
        output_dir=output_dir,
        cells_path=CELLS_PATH,
        web_dir=REPO_ROOT / "web",
        config_path=CONFIG_PATH,
    )
    client = TestClient(app)

    for path in (
        "/api/summary",
        "/api/incidents",
        "/api/traffic",
        "/api/cells",
        "/api/timeline",
        "/api/sleeping-cells",
        "/api/evaluation",
        "/api/benchmark",
    ):
        resp = client.get(path)
        assert resp.status_code == 200, f"{path} failed: {resp.text}"
        body = resp.json()
        assert body.get("handover_ref") == "NOC-5346", f"Missing handover_ref on {path}"

    eval_body = client.get("/api/evaluation").json()
    assert eval_body["A1"] == 272759
    assert eval_body["A2"] == 74753.0
    assert eval_body["A3"] == 17
    assert eval_body["A4"] == 42.09
    assert eval_body["A5"] == "MH4695-1,MH4799-1,MH5483-3,MH5558-1,MH9234-1,MH9451-3"
