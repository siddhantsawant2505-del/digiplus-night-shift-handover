"""End-to-end check of traffic and incidents on the raw data.

Usage:
    python scripts/inspect_pipeline.py [--data-dir data/raw] [--config config.yaml]

The script reads the raw files with the same functions the pipeline uses:
ingest (with prb_util normalised per vendor), dedupe, ordering, traffic,
cell runs, consolidation and planned/unplanned classification. It prints a
short summary and a sample of incidents. It writes no files.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.config import Config, load_config  # noqa: E402
from noc.dedupe import resolve_duplicates  # noqa: E402
from noc.incidents import consolidate, find_cell_runs  # noqa: E402
from noc.ingest import iter_readings, load_cells, load_windows  # noqa: E402
from noc.maintenance import classify  # noqa: E402
from noc.ordering import build_series  # noqa: E402
from noc.traffic import compute_traffic  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check traffic and incidents on the raw data.")
    parser.add_argument("--data-dir", default="data/raw", help="folder with the raw files")
    parser.add_argument("--config", default="config.yaml", help="pipeline config file")
    args = parser.parse_args(argv)

    data_dir = Path(args.data_dir)
    for name in ("kpi_5min.csv", "cells.csv", "maintenance.csv"):
        if not (data_dir / name).is_file():
            print(f"missing file: {data_dir / name}", file=sys.stderr)
            return 2

    config_path = Path(args.config)
    config = load_config(config_path) if config_path.is_file() else Config()

    cells = load_cells(data_dir / "cells.csv")
    windows = load_windows(data_dir / "maintenance.csv")

    rows_read = 0
    prb_missing = 0
    prb_max = None
    for reading in iter_readings(data_dir / "kpi_5min.csv", cells):
        rows_read += 1
        if reading.prb_util is None:
            prb_missing += 1
        else:
            prb_max = reading.prb_util if prb_max is None else max(prb_max, reading.prb_util)

    clean = resolve_duplicates(iter_readings(data_dir / "kpi_5min.csv", cells))
    series = build_series(clean.values())

    print("READ SUMMARY")
    print("=" * 12)
    print(f"rows read: {rows_read}")
    print(f"clean readings: {len(clean)}")
    print(f"duplicates removed: {rows_read - len(clean)}")
    print(f"cells in series: {len(series)}")
    print(f"prb_util None: {prb_missing}, max after normalisation: {prb_max:g}" if prb_max else f"prb_util None: {prb_missing}")

    total_bytes = 0
    per_cell: dict[str, int] = {}
    for cell_id, readings in series.items():
        per_cell[cell_id] = sum(compute_traffic(readings))
        total_bytes += per_cell[cell_id]
    print()
    print("TRAFFIC")
    print("=" * 7)
    print(f"total bytes: {total_bytes}")
    print(f"total GB: {total_bytes / config.bytes_per_gb:g}")
    print("top cells by bytes:")
    for cell_id, value in sorted(per_cell.items(), key=lambda item: item[1], reverse=True)[:5]:
        print(f"  {cell_id}: {value} bytes ({value / config.bytes_per_gb:.4f} GB)")
    zero_cells = sum(1 for value in per_cell.values() if value == 0)
    print(f"cells with no traffic at all: {zero_cells}")

    runs = []
    for cell_id, readings in series.items():
        site_id = cells[cell_id].site_id if cell_id in cells else ""
        runs.extend(
            find_cell_runs(
                readings,
                config.interval_minutes,
                config.min_consecutive_down,
                site_id=site_id,
            )
        )
    incidents = [classify(incident, windows) for incident in consolidate(runs)]

    print()
    print("INCIDENTS")
    print("=" * 9)
    print(f"cell runs: {len(runs)}")
    print(f"incidents: {len(incidents)}")
    planned = [incident for incident in incidents if incident.classification == "PLANNED"]
    unplanned = [incident for incident in incidents if incident.classification == "UNPLANNED"]
    print(f"PLANNED: {len(planned)}, UNPLANNED: {len(unplanned)}")

    print()
    print(f"{'id':<10}{'site':<10}{'cells':<7}{'start (UTC)':<22}{'duration':<10}{'class':<12}{'ticket'}")
    for incident in incidents[:10]:
        print(
            f"{incident.incident_id:<10}{incident.site_id:<10}{incident.n_cells:<7}"
            f"{incident.start.strftime('%Y-%m-%d %H:%M'):<22}"
            f"{str(incident.duration_min) + ' min':<10}"
            f"{incident.classification:<12}{incident.ticket or '-'}"
        )
    if len(incidents) > 10:
        print(f"... and {len(incidents) - 10} more")

    planned_only = [incident for incident in planned]
    if planned_only:
        print()
        print("planned incidents:")
        for incident in planned_only:
            print(
                f"  {incident.incident_id} {incident.site_id} "
                f"{incident.start.strftime('%Y-%m-%d %H:%M')} "
                f"{incident.duration_min} min cells={list(incident.cell_ids)} ticket={incident.ticket}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
