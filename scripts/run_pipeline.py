"""CLI entry point for the streaming NOC KPI pipeline."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Sequence


def _ensure_src_on_path() -> None:
    src_dir = str(Path(__file__).resolve().parents[1] / "src")
    if src_dir not in sys.path:
        sys.path.insert(0, src_dir)
    existing = os.environ.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p] if existing else []
    if src_dir not in parts:
        os.environ["PYTHONPATH"] = os.pathsep.join([src_dir, *parts]) if parts else src_dir


def main(argv: Sequence[str] | None = None) -> int:
    _ensure_src_on_path()
    from noc.benchmark import run_benchmark
    from noc.evaluation import build_evaluation
    from noc.pipeline import run_pipeline
    from noc.sleeping import run_sleeping_detection

    parser = argparse.ArgumentParser(description="Run the streaming NOC KPI pipeline.")
    parser.add_argument("--workers", type=int, default=None, help="Number of worker processes.")
    parser.add_argument("--kpi", default="data/raw/kpi_5min.csv", help="Path to kpi_5min.csv.")
    parser.add_argument("--cells", default="data/raw/cells.csv", help="Path to cells.csv.")
    parser.add_argument(
        "--maintenance",
        default="data/raw/maintenance.csv",
        help="Path to maintenance.csv.",
    )
    parser.add_argument("--output-dir", default="data/output", help="Directory for output JSON files.")
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml.")
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Also run 1 vs 4 worker benchmark and write benchmark.json.",
    )
    args = parser.parse_args(argv)

    result = run_pipeline(
        kpi_path=args.kpi,
        cells_path=args.cells,
        maintenance_path=args.maintenance,
        output_dir=args.output_dir,
        config_path=args.config,
        workers=args.workers,
    )

    if args.benchmark:
        run_benchmark(
            kpi_path=args.kpi,
            cells_path=args.cells,
            maintenance_path=args.maintenance,
            output_dir=args.output_dir,
            config_path=args.config,
        )

    sleeping_analysis = run_sleeping_detection(
        kpi_path=args.kpi,
        cells_path=args.cells,
        maintenance_path=args.maintenance,
        output_path=Path(args.output_dir) / "sleeping_cells.json",
        config_path=args.config,
    )
    evaluation = build_evaluation(
        output_dir=args.output_dir,
        config_path=args.config,
    )

    print(
        f"workers={result.clean_summary['workers']} "
        f"rows_read={result.clean_summary['rows_read']} "
        f"clean_readings={result.clean_summary['clean_readings']} "
        f"duplicates_removed={result.clean_summary['duplicates_removed']} "
        f"late_rows={result.clean_summary['late_rows']} "
        f"total_traffic_gb={result.total_traffic_gb:.6f} "
        f"mean_prb={result.prb_summary['mean']:.6f} "
        f"sleeping_cells={len(sleeping_analysis.sleeping_cells)} "
        f"A3_unplanned={evaluation['A3']} "
        f"dedupe_seconds={result.clean_summary['dedupe_seconds']:.6f} "
        f"total_seconds={result.clean_summary['total_seconds']:.6f}"
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
