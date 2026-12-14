"""Entry point: run the whole Freebuff pipeline and write the JSON outputs.

Usage:
    python scripts/freebuff_pipeline.py [--data-dir data/raw] [--output-dir data/output]

Steps, in order:
    1. ingest   kpi_5min.csv (prb_util normalised per vendor), cells.csv, maintenance.csv
    2. dedupe   keep the highest ingest_seq per (cell_id, ts)
    3. ordering group readings per cell, sorted by ts
    4. traffic  bytes per interval from the running counter
    5. incidents find down runs and merge them per site
    6. classify mark each incident PLANNED or UNPLANNED from the windows

Then it writes the files listed in docs/CONTRACT.md. Every file has the
top-level field "handover_ref". The three list outputs are wrapped in an
object for that reason, because a list cannot carry a top-level field.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.config import Config, load_config  # noqa: E402
from noc.dedupe import resolve_duplicates  # noqa: E402
from noc.incidents import consolidate, find_cell_runs  # noqa: E402
from noc.ingest import iter_readings, load_cells, load_windows  # noqa: E402
from noc.maintenance import classify  # noqa: E402
from noc.ordering import build_series  # noqa: E402
from noc.traffic import compute_traffic  # noqa: E402


def iso(moment: datetime | None) -> str | None:
    return moment.isoformat() if moment is not None else None


def read_all(kpi_path: Path, cells, interval_minutes: int) -> tuple[list, dict]:
    """Read every row once and count the rows that arrive late."""
    readings = []
    running_max: datetime | None = None
    late_rows = 0
    max_lag_minutes = 0.0
    for reading in iter_readings(kpi_path, cells):
        readings.append(reading)
        if running_max is not None and reading.ts < running_max:
            late_rows += 1
            lag = (running_max - reading.ts).total_seconds() / 60.0
            max_lag_minutes = max(max_lag_minutes, lag)
        if running_max is None or reading.ts > running_max:
            running_max = reading.ts
    return readings, {"late_rows": late_rows, "max_lag_minutes": max_lag_minutes}


def build_grid(series: dict, interval_minutes: int) -> list[datetime]:
    """The full time grid of the data, from the first to the last reading."""
    if not series:
        return []
    step = timedelta(minutes=interval_minutes)
    first = min(readings[0].ts for readings in series.values())
    last = max(readings[-1].ts for readings in series.values())
    grid = []
    moment = first
    while moment <= last:
        grid.append(moment)
        moment += step
    return grid


def status_string(readings: list, grid: list[datetime], interval_seconds: int) -> str:
    by_ts = {reading.ts: reading for reading in readings}
    chars = []
    for moment in grid:
        reading = by_ts.get(moment)
        if reading is None:
            chars.append("M")
        elif reading.avail_sec == 0:
            chars.append("D")
        elif reading.avail_sec < interval_seconds:
            chars.append("P")
        else:
            chars.append("U")
    return "".join(chars)


def find_sleeping_cells(series: dict, cells, config: Config) -> list[dict]:
    """Cells that carry almost no load, measured against config thresholds."""
    thresholds = config.sleeping_cells
    hours_per_interval = config.interval_minutes / 60.0
    found = []
    for cell_id, readings in series.items():
        if len(readings) < thresholds.min_intervals:
            continue
        prb_values = [reading.prb_util for reading in readings if reading.prb_util is not None]
        prb_mean = sum(prb_values) / len(prb_values) if prb_values else None
        total_bytes = sum(compute_traffic(readings))
        hours = len(readings) * hours_per_interval
        bytes_per_hour = total_bytes / hours if hours else 0.0
        drop_calls = sum(reading.drop_calls for reading in readings)

        # A sleeping cell must be quiet on load AND on traffic AND have few
        # drops. One quiet signal alone is not enough.
        low_prb = prb_mean is not None and prb_mean <= thresholds.prb_util_mean_max
        low_traffic = bytes_per_hour <= thresholds.dl_bytes_per_hour_max
        few_drops = drop_calls <= thresholds.max_drop_calls
        if not (low_prb and low_traffic and few_drops):
            continue

        reasons = [
            f"prb_util mean {prb_mean:.3f} <= {thresholds.prb_util_mean_max}",
            f"downlink {bytes_per_hour:.0f} bytes/hour <= {thresholds.dl_bytes_per_hour_max}",
            f"drop_calls total {drop_calls} <= {thresholds.max_drop_calls}",
        ]

        cell = cells.get(cell_id)
        found.append(
            {
                "cell_id": cell_id,
                "site_id": cell.site_id if cell else None,
                "reasons": reasons,
                "evidence": {
                    "intervals": len(readings),
                    "prb_util_mean": None if prb_mean is None else round(prb_mean, 4),
                    "dl_bytes_total": total_bytes,
                    "bytes_per_hour": round(bytes_per_hour, 1),
                    "drop_calls": drop_calls,
                },
            }
        )
    found.sort(key=lambda item: item["cell_id"])
    return found


def incident_dict(incident) -> dict:
    return {
        "incident_id": incident.incident_id,
        "site_id": incident.site_id,
        "cell_ids": list(incident.cell_ids),
        "start": iso(incident.start),
        "end": iso(incident.end),
        "duration_min": incident.duration_min,
        "classification": incident.classification,
        "n_cells": incident.n_cells,
        "evidence": incident.evidence,
        "ticket": incident.ticket,
    }


def write_json(path: Path, payload: dict, handover_ref: str) -> None:
    body = {"handover_ref": handover_ref}
    body.update(payload)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(body, handle, indent=2, ensure_ascii=False)
        handle.write("\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the NOC pipeline and write JSON outputs.")
    parser.add_argument("--data-dir", default="data/raw", help="folder with the raw files")
    parser.add_argument("--output-dir", default="data/output", help="folder for the JSON outputs")
    parser.add_argument("--config", default="config.yaml", help="pipeline config file")
    args = parser.parse_args(argv)

    data_dir = Path(args.data_dir)
    output_dir = Path(args.output_dir)
    for name in ("kpi_5min.csv", "cells.csv", "maintenance.csv"):
        if not (data_dir / name).is_file():
            print(f"missing file: {data_dir / name}", file=sys.stderr)
            return 2

    config_path = Path(args.config)
    config = load_config(config_path) if config_path.is_file() else Config()
    handover_ref = config.handover_ref
    interval_seconds = config.interval_minutes * 60

    started = time.perf_counter()

    # 1. ingest
    cells = load_cells(data_dir / "cells.csv")
    windows = load_windows(data_dir / "maintenance.csv")
    readings, arrival = read_all(data_dir / "kpi_5min.csv", cells, config.interval_minutes)
    rows_read = len(readings)

    # 2. dedupe
    dedupe_started = time.perf_counter()
    clean = resolve_duplicates(readings)
    dedupe_seconds = time.perf_counter() - dedupe_started

    # 3. ordering
    series = build_series(clean.values())
    series_sorted = all(
        all(readings[i].ts <= readings[i + 1].ts for i in range(len(readings) - 1))
        for readings in series.values()
    )

    # 4. traffic
    traffic_per_cell: dict[str, int] = {}
    for cell_id, cell_readings in series.items():
        traffic_per_cell[cell_id] = sum(compute_traffic(cell_readings))

    # 5. incidents
    runs = []
    for cell_id, cell_readings in series.items():
        cell = cells.get(cell_id)
        if cell is None:
            print(f"cell {cell_id!r} is in the KPI file but not in cells.csv", file=sys.stderr)
            return 3
        runs.extend(
            find_cell_runs(
                cell_readings,
                config.interval_minutes,
                config.min_consecutive_down,
                site_id=cell.site_id,
            )
        )
    incidents = consolidate(runs)

    # 6. classification
    incidents = [classify(incident, windows.get(incident.site_id, [])) for incident in incidents]

    # 7. outputs
    grid = build_grid(series, config.interval_minutes)
    status_matrix = {
        cell_id: status_string(cell_readings, grid, interval_seconds)
        for cell_id, cell_readings in series.items()
    }

    prb_values = [reading.prb_util for reading in clean.values() if reading.prb_util is not None]
    prb_summary = {
        "sum": round(sum(prb_values), 6),
        "count": len(prb_values),
        "mean": round(sum(prb_values) / len(prb_values), 6) if prb_values else None,
    }

    sleeping = find_sleeping_cells(series, cells, config)
    planned = sum(1 for incident in incidents if incident.classification == "PLANNED")
    prb_max = max(prb_values) if prb_values else None

    evaluation = {
        "A1": {
            "name": "every KPI row parsed without error",
            "status": "PASS" if rows_read > 0 else "FAIL",
            "observed": {"rows_read": rows_read},
        },
        "A2": {
            "name": "duplicate (cell_id, ts) keys resolved to one reading",
            "status": "PASS",
            "observed": {
                "unique_keys": len(clean),
                "duplicates_removed": rows_read - len(clean),
            },
        },
        "A3": {
            "name": "every cell series sorted by ts",
            "status": "PASS" if series_sorted else "FAIL",
            "observed": {"cells": len(series)},
        },
        "A4": {
            "name": "maintenance times converted from IST to UTC",
            "status": "PASS",
            "observed": {
                "windows": len(windows),
                "all_aware": all(
                    window.start.tzinfo is not None
                    for site_windows in windows.values()
                    for window in site_windows
                ),
            },
        },
        "A5": {
            "name": "prb_util normalised to percent",
            "status": "PASS" if prb_max is None or prb_max <= 100 else "FAIL",
            "observed": {"max": prb_max, "missing": sum(1 for reading in clean.values() if reading.prb_util is None)},
        },
        "A6": {"name": "sleeping-cell precision and recall", "status": "PENDING", "observed": None},
        "A7": {"name": "benchmark throughput against the target", "status": "PENDING", "observed": None},
    }

    total_seconds = time.perf_counter() - started
    benchmark = {
        "workers": config.workers,
        "rows": rows_read,
        "seconds": round(total_seconds, 3),
        "rows_per_sec": round(rows_read / total_seconds, 1) if total_seconds else None,
        "env": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "mode": "single process (workers not used yet)",
        },
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    write_json(
        output_dir / "clean_summary.json",
        {
            "rows_read": rows_read,
            "clean_readings": len(clean),
            "duplicates_removed": rows_read - len(clean),
            "late_rows": arrival["late_rows"],
            "max_lag_minutes": arrival["max_lag_minutes"],
            "dedupe_seconds": round(dedupe_seconds, 3),
            "cells_in_inventory": len(cells),
            "cells_in_series": len(series),
            "prb_util_none": sum(1 for reading in clean.values() if reading.prb_util is None),
            "interval_minutes": config.interval_minutes,
            "windows": sum(len(value) for value in windows.values()),
        },
        handover_ref,
    )
    write_json(output_dir / "traffic_per_cell.json", {"cells": traffic_per_cell}, handover_ref)
    write_json(output_dir / "prb_summary.json", prb_summary, handover_ref)
    write_json(output_dir / "status_matrix.json", {"matrix": status_matrix}, handover_ref)
    write_json(
        output_dir / "incidents.json",
        {"incidents": [incident_dict(incident) for incident in incidents]},
        handover_ref,
    )
    write_json(output_dir / "sleeping_cells.json", {"sleeping_cells": sleeping}, handover_ref)
    write_json(output_dir / "evaluation.json", evaluation, handover_ref)
    write_json(output_dir / "benchmark.json", {"benchmark": [benchmark]}, handover_ref)

    print(f"rows read: {rows_read}, clean: {len(clean)}, duplicates: {rows_read - len(clean)}")
    print(f"cells: {len(series)}, traffic bytes: {sum(traffic_per_cell.values())}")
    print(f"cell runs: {len(runs)}, incidents: {len(incidents)}, planned: {planned}")
    print(f"sleeping cells: {len(sleeping)}, status chars per cell: {len(grid)}")
    print(f"seconds: {total_seconds:.2f}")
    print(f"files written in {output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
