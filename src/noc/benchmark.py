"""Benchmark runner for the streaming NOC pipeline (1 vs 4 workers)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
from pathlib import Path
from typing import Any, Sequence

from .pipeline import run_pipeline


def collect_environment() -> dict[str, Any]:
    """Return runtime environment metadata for benchmark records."""
    return {
        "cpu_count": os.cpu_count(),
        "python_version": platform.python_version(),
        "os": platform.platform(),
    }


def run_benchmark(
    kpi_path: str | Path = "data/raw/kpi_5min.csv",
    cells_path: str | Path | None = "data/raw/cells.csv",
    maintenance_path: str | Path | None = "data/raw/maintenance.csv",
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    worker_counts: Sequence[int] = (1, 4),
) -> list[dict[str, Any]]:
    """Run the pipeline for each worker count and write benchmark.json."""
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    env = collect_environment()
    records: list[dict[str, Any]] = []

    for workers in worker_counts:
        result = run_pipeline(
            kpi_path=kpi_path,
            cells_path=cells_path,
            maintenance_path=maintenance_path,
            output_dir=out_path,
            config_path=config_path,
            workers=workers,
        )
        rows = int(result.clean_summary["rows_read"])
        seconds = float(result.total_seconds)
        rows_per_sec = round(rows / seconds, 2) if seconds > 0 else 0.0
        records.append(
            {
                "workers": workers,
                "rows": rows,
                "seconds": round(seconds, 6),
                "rows_per_sec": rows_per_sec,
                "env": dict(env),
            }
        )

    with open(out_path / "benchmark.json", "w", encoding="utf-8") as handle:
        json.dump(records, handle, indent=2)

    return records


def _ensure_src_on_path() -> None:
    src_dir = str(Path(__file__).resolve().parents[1])
    if src_dir not in sys.path:
        sys.path.insert(0, src_dir)
    existing = os.environ.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p] if existing else []
    if src_dir not in parts:
        os.environ["PYTHONPATH"] = os.pathsep.join([src_dir, *parts]) if parts else src_dir


def main(argv: Sequence[str] | None = None) -> int:
    _ensure_src_on_path()
    parser = argparse.ArgumentParser(description="Benchmark NOC streaming pipeline.")
    parser.add_argument("--kpi", default="data/raw/kpi_5min.csv")
    parser.add_argument("--cells", default="data/raw/cells.csv")
    parser.add_argument("--maintenance", default="data/raw/maintenance.csv")
    parser.add_argument("--output-dir", default="data/output")
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 4])
    args = parser.parse_args(argv)

    records = run_benchmark(
        kpi_path=args.kpi,
        cells_path=args.cells,
        maintenance_path=args.maintenance,
        output_dir=args.output_dir,
        config_path=args.config,
        worker_counts=args.workers,
    )
    print(json.dumps(records, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
