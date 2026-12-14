"""Build A1..A7 evaluation report and baseline snapshot from pipeline outputs."""

from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import Any

import yaml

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


def _load_cr_min_consecutive(config_path: str | Path | None, default: int = 3) -> int:
    if config_path is None or not Path(config_path).is_file():
        return default
    with open(config_path, "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}
    rules = raw.get("rules") or {}
    cr = rules.get("change_request") or {}
    if "min_consecutive_down" in cr:
        return int(cr["min_consecutive_down"])
    return default


def _compute_baseline_a1_a5(
    out_dir: Path, bytes_per_gb: float, prefer_baseline_copies: bool = False
) -> dict[str, Any]:
    """Compute A1..A5 from baseline output files (preferring *_baseline.json after late merge)."""

    def _pick(name: str) -> Path:
        base_copy = out_dir / f"{name}_baseline.json"
        live = out_dir / f"{name}.json"
        if prefer_baseline_copies and base_copy.is_file():
            if name == "sleeping_cells" and live.is_file():
                base_data = _read_json(base_copy, [])
                live_data = _read_json(live, [])
                if not base_data and live_data:
                    return live
            return base_copy
        return live

    clean_summary = _read_json(_pick("clean_summary"), {})
    traffic_per_cell = _read_json(_pick("traffic_per_cell"), {})
    incidents = _read_json(_pick("incidents"), [])
    prb_summary = _read_json(_pick("prb_summary"), {})
    sleeping_cells = _read_json(_pick("sleeping_cells"), [])

    total_traffic_bytes = sum(int(v) for v in traffic_per_cell.values())
    return {
        "A1": int(clean_summary.get("clean_readings", 0)),
        "A2": round(total_traffic_bytes / bytes_per_gb, 2),
        "A3": sum(1 for inc in incidents if inc.get("classification") == "UNPLANNED"),
        "A4": round(float(prb_summary.get("mean", 0.0)), 2),
        "A5": ",".join(
            str(item["cell_id"]) for item in sleeping_cells if "cell_id" in item
        ),
    }


def _recompute_unplanned_count_from_state(
    out_dir: Path,
    interval_minutes: int,
    min_consecutive: int,
    cells_path: str | Path,
    maintenance_path: str | Path,
) -> int:
    """Compute UNPLANNED incident count from state/clean_series.json using min_consecutive."""
    from .incidents import consolidate, find_cell_runs
    from .ingest import load_cells, load_windows
    from .late import read_clean_series
    from .maintenance import classify

    state_dir = out_dir / "state"
    series_by_cell = read_clean_series(state_dir)
    cells = load_cells(cells_path) if Path(cells_path).is_file() else {}
    windows_by_site = (
        load_windows(maintenance_path) if Path(maintenance_path).is_file() else {}
    )

    all_runs: list[Any] = []
    find_sig = inspect.signature(find_cell_runs)
    accepts_site_id = "site_id" in find_sig.parameters
    for cid, series in sorted(series_by_cell.items()):
        site_id = cells[cid].site_id if cid in cells else ""
        if accepts_site_id:
            all_runs.extend(
                find_cell_runs(series, interval_minutes, min_consecutive, site_id=site_id)
            )
        else:
            all_runs.extend(find_cell_runs(series, interval_minutes, min_consecutive))

    consolidate_sig = inspect.signature(consolidate)
    if "cells" in consolidate_sig.parameters:
        raw_incidents = consolidate(all_runs, cells=cells)
    else:
        raw_incidents = consolidate(all_runs)
    classified = [
        classify(inc, windows_by_site.get(inc.site_id, [])) for inc in raw_incidents
    ]
    return sum(1 for inc in classified if inc.classification == "UNPLANNED")


def build_evaluation(
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    overwrite_baseline: bool = False,
    change_request: bool | None = None,
    cells_path: str | Path = "data/raw/cells.csv",
    maintenance_path: str | Path = "data/raw/maintenance.csv",
) -> dict[str, Any]:
    """Build A1..A7 from pipeline JSON outputs and save evaluation.json + baseline snapshot."""
    out_dir = Path(output_dir)
    if config_path is not None and Path(config_path).is_file():
        config = load_config(config_path)
    else:
        config = Config()

    bytes_per_gb = float(config.bytes_per_gb) if config.bytes_per_gb else 1e9
    meta = _read_json(out_dir / "state" / "meta.json", {})
    cr_active = (
        bool(change_request)
        if change_request is not None
        else bool(isinstance(meta, dict) and meta.get("late_applied"))
    )

    baseline_path = out_dir / "evaluation_baseline.json"
    if overwrite_baseline or not baseline_path.is_file():
        baseline = _compute_baseline_a1_a5(
            out_dir, bytes_per_gb, prefer_baseline_copies=cr_active
        )
        _write_json(baseline_path, baseline)
    else:
        baseline = _read_json(baseline_path, {})

    if not cr_active:
        current = _compute_baseline_a1_a5(
            out_dir, bytes_per_gb, prefer_baseline_copies=False
        )
        evaluation: dict[str, Any] = {
            "A1": int(current["A1"]),
            "A2": float(current["A2"]),
            "A3": int(current["A3"]),
            "A4": float(current["A4"]),
            "A5": str(current["A5"]),
            "A6": "PENDING",
            "A7": "PENDING",
        }
    else:
        traffic_per_cell = _read_json(out_dir / "traffic_per_cell.json", {})
        total_traffic_bytes = sum(int(v) for v in traffic_per_cell.values())
        a6_gb = round(total_traffic_bytes / bytes_per_gb, 2)

        cr_min_consec = _load_cr_min_consecutive(config_path, default=3)
        meta_min = meta.get("min_consecutive_down") if isinstance(meta, dict) else None
        if meta_min == cr_min_consec and (out_dir / "incidents.json").is_file():
            incidents = _read_json(out_dir / "incidents.json", [])
            a7_unplanned = sum(
                1 for inc in incidents if inc.get("classification") == "UNPLANNED"
            )
        elif (out_dir / "state" / "clean_series.json").is_file():
            a7_unplanned = _recompute_unplanned_count_from_state(
                out_dir=out_dir,
                interval_minutes=config.interval_minutes,
                min_consecutive=cr_min_consec,
                cells_path=cells_path,
                maintenance_path=maintenance_path,
            )
        else:
            incidents = _read_json(out_dir / "incidents.json", [])
            a7_unplanned = sum(
                1 for inc in incidents if inc.get("classification") == "UNPLANNED"
            )

        evaluation = {
            "A1": int(baseline["A1"]),
            "A2": float(baseline["A2"]),
            "A3": int(baseline["A3"]),
            "A4": float(baseline["A4"]),
            "A5": str(baseline["A5"]),
            "A6": a6_gb,
            "A7": int(a7_unplanned),
        }

    _write_json(out_dir / "evaluation.json", evaluation)
    return evaluation


def format_comparison(
    evaluation: dict[str, Any], baseline: dict[str, Any] | None = None
) -> str:
    """Format a side-by-side Baseline vs Change-Request comparison table."""
    base = baseline if baseline is not None else evaluation
    lines = [
        "Metric                          Baseline        Change Request",
        "------------------------------  --------------  --------------",
        f"Clean readings (A1)             {base.get('A1', '-'):<14}  -",
        f"Total traffic GB (A2 vs A6)     {base.get('A2', '-'):<14}  {evaluation.get('A6', 'PENDING')}",
        f"Unplanned incidents (A3 vs A7)  {base.get('A3', '-'):<14}  {evaluation.get('A7', 'PENDING')}",
        f"Mean PRB % (A4)                 {base.get('A4', '-'):<14}  -",
        f"Sleeping cells (A5)             {base.get('A5', '-')}",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    result = build_evaluation()
    print(json.dumps(result, indent=2))
    print()
    baseline_data = _read_json(Path("data/output/evaluation_baseline.json"), result)
    print(format_comparison(result, baseline_data))
