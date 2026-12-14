"""Benchmark runner for the streaming NOC pipeline (1 vs 4 workers)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any, Sequence

from .pipeline import apply_late_rows, run_pipeline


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


def run_late_benchmark(
    late_path: str | Path = "data/raw/kpi_late.csv",
    cells_path: str | Path | None = "data/raw/cells.csv",
    maintenance_path: str | Path | None = "data/raw/maintenance.csv",
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    worker_counts: Sequence[int] = (1, 4),
) -> list[dict[str, Any]]:
    """Benchmark incremental --late processing on isolated copies of persisted state."""
    out_path = Path(output_dir)
    if not (out_path / "state" / "clean_series.json").is_file():
        raise FileNotFoundError(
            f"Missing persisted state at {out_path / 'state'}; run main pipeline first."
        )

    env = collect_environment()
    records: list[dict[str, Any]] = []
    with open(late_path, "r", encoding="utf-8") as handle:
        late_rows_count = max(0, sum(1 for _ in handle) - 1)

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_root = Path(tmp_dir)
        for workers in worker_counts:
            work_dir = tmp_root / f"w_{workers}"
            shutil.copytree(out_path / "state", work_dir / "state")
            for name in ("sleeping_cells.json", "evaluation_baseline.json"):
                src_file = out_path / name
                if src_file.is_file():
                    shutil.copy2(src_file, work_dir / name)

            result = apply_late_rows(
                late_path=late_path,
                cells_path=cells_path,
                maintenance_path=maintenance_path,
                output_dir=work_dir,
                config_path=config_path,
                workers=workers,
            )
            seconds = float(result.total_seconds)
            rows_per_sec = round(late_rows_count / seconds, 2) if seconds > 0 else 0.0
            records.append(
                {
                    "workers": workers,
                    "rows": late_rows_count,
                    "seconds": round(seconds, 6),
                    "rows_per_sec": rows_per_sec,
                    "env": dict(env),
                }
            )

    with open(out_path / "benchmark_late.json", "w", encoding="utf-8") as handle:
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
    parser.add_argument("--late", default=None, help="Optional late CSV to benchmark incrementally.")
    args = parser.parse_args(argv)

    if args.late is not None:
        records = run_late_benchmark(
            late_path=args.late,
            cells_path=args.cells,
            maintenance_path=args.maintenance,
            output_dir=args.output_dir,
            config_path=args.config,
            worker_counts=args.workers,
        )
    else:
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
