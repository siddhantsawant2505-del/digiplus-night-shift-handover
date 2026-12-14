"""Build A1..A7 evaluation report and baseline snapshot from pipeline outputs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .config import Config, load_config


def _read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)


def build_evaluation(
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    overwrite_baseline: bool = False,
) -> dict[str, Any]:
    """Build A1..A7 from pipeline JSON outputs and save evaluation.json + baseline snapshot."""
    out_dir = Path(output_dir)
    if config_path is not None and Path(config_path).is_file():
        config = load_config(config_path)
    else:
        config = Config()

    clean_summary = _read_json(out_dir / "clean_summary.json", {})
    traffic_per_cell = _read_json(out_dir / "traffic_per_cell.json", {})
    incidents = _read_json(out_dir / "incidents.json", [])
    prb_summary = _read_json(out_dir / "prb_summary.json", {})
    sleeping_cells = _read_json(out_dir / "sleeping_cells.json", [])

    total_traffic_bytes = sum(int(v) for v in traffic_per_cell.values())
    bytes_per_gb = float(config.bytes_per_gb) if config.bytes_per_gb else 1e9
    total_traffic_gb = round(total_traffic_bytes / bytes_per_gb, 2)

    unplanned_count = sum(
        1 for inc in incidents if inc.get("classification") == "UNPLANNED"
    )
    mean_prb = round(float(prb_summary.get("mean", 0.0)), 2)
    sleeping_ids = ",".join(
        str(item["cell_id"]) for item in sleeping_cells if "cell_id" in item
    )

    evaluation: dict[str, Any] = {
        "A1": int(clean_summary.get("clean_readings", 0)),
        "A2": total_traffic_gb,
        "A3": unplanned_count,
        "A4": mean_prb,
        "A5": sleeping_ids,
        "A6": "PENDING",
        "A7": "PENDING",
    }

    _write_json(out_dir / "evaluation.json", evaluation)

    baseline_path = out_dir / "evaluation_baseline.json"
    if overwrite_baseline or not baseline_path.is_file():
        baseline = {key: evaluation[key] for key in ("A1", "A2", "A3", "A4", "A5")}
        _write_json(baseline_path, baseline)

    return evaluation


if __name__ == "__main__":
    result = build_evaluation()
    print(json.dumps(result, indent=2))
