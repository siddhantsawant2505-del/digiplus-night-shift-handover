"""Streaming multiprocessing NOC KPI pipeline."""

from __future__ import annotations

import inspect
import json
import multiprocessing
import os
import queue
import time
import traceback
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from .config import Config, load_config
from .dedupe import resolve_duplicates
from .incidents import consolidate, find_cell_runs
from .ingest import iter_readings, load_cells, load_windows
from .maintenance import classify
from .metrics import (
    align_status_string,
    build_evaluation,
    build_status_string,
    day_start_utc,
    evaluate_sleeping_cell,
    grid_interval_count,
    merge_prb_summaries,
    serialize_incidents,
    summarize_prb,
)
from .models import Cell, Incident, Reading
from .ordering import build_series
from .traffic import compute_traffic


@dataclass(frozen=True)
class PipelineResult:
    """In-memory summary returned by run_pipeline()."""

    clean_summary: dict[str, Any]
    traffic_per_cell: dict[str, int]
    prb_summary: dict[str, float | int]
    status_matrix: dict[str, str]
    incidents: list[Incident]
    sleeping_cells: list[dict[str, Any]]
    evaluation: dict[str, Any]
    total_traffic_gb: float
    total_seconds: float


def route_worker(cell_id: str, workers: int) -> int:
    """Deterministically map a cell_id to a worker index using zlib.crc32."""
    return zlib.crc32(cell_id.encode("utf-8")) % workers


def _find_runs_takes_mapping() -> bool:
    """Check whether incidents.find_cell_runs expects a dict[str, list[Reading]] or list[Reading]."""
    sig = inspect.signature(find_cell_runs)
    params = list(sig.parameters.values())
    if not params:
        return False
    ann = params[0].annotation
    if ann is inspect.Parameter.empty:
        return False
    ann_str = str(ann)
    return "dict" in ann_str or "Mapping" in ann_str


def _consolidate_runs(runs: list[Any], cells: dict[str, Cell]) -> list[Incident]:
    """Call incidents.consolidate, passing cells if its signature accepts it."""
    sig = inspect.signature(consolidate)
    params = sig.parameters
    if "cells" in params:
        return list(consolidate(runs, cells=cells))
    positional = [
        p
        for p in params.values()
        if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if len(positional) >= 2:
        return list(consolidate(runs, cells))
    return list(consolidate(runs))


def _worker_main(
    worker_id: int,
    in_queue: Any,
    result_queue: Any,
    cells: dict[str, Cell],
    config: Config,
) -> None:
    """Consume batches of Reading objects, dedupe, and compute per-cell partials."""
    try:
        stats = {"rows_read": 0, "late_rows": 0}
        max_ts_by_cell: dict[str, datetime] = {}

        def _stream_from_queue() -> Iterator[Reading]:
            while True:
                batch = in_queue.get()
                if batch is None:
                    break
                for reading in batch:
                    stats["rows_read"] += 1
                    prev_max = max_ts_by_cell.get(reading.cell_id)
                    if prev_max is None or reading.ts > prev_max:
                        max_ts_by_cell[reading.cell_id] = reading.ts
                    elif reading.ts < prev_max:
                        stats["late_rows"] += 1
                    yield reading

        clean_map = resolve_duplicates(_stream_from_queue())
        dedupe_done_ts = time.perf_counter()
        clean_count = len(clean_map)

        series_by_cell = build_series(clean_map.values())
        del clean_map

        n_intervals = grid_interval_count(config.interval_minutes)
        min_ts: datetime | None = None
        for cell_series in series_by_cell.values():
            if cell_series:
                first_ts = cell_series[0].ts
                if min_ts is None or first_ts < min_ts:
                    min_ts = first_ts

        local_grid_start = day_start_utc(min_ts) if min_ts is not None else None

        cell_traffic: dict[str, int] = {}
        cell_prb: dict[str, tuple[float, int, int]] = {}
        cell_status: dict[str, str] = {}
        sleeping_cells: list[dict[str, Any]] = []
        cell_runs: list[Any] = []

        runs_takes_mapping = _find_runs_takes_mapping()
        runs_accepts_site_id = "site_id" in inspect.signature(find_cell_runs).parameters
        if runs_takes_mapping and series_by_cell:
            cell_runs.extend(
                find_cell_runs(series_by_cell, config.interval_minutes, config.min_consecutive_down)
            )

        for cell_id in sorted(series_by_cell):
            cell_series = series_by_cell[cell_id]
            traffic_deltas = compute_traffic(cell_series)
            traffic_bytes = int(sum(traffic_deltas))
            cell_traffic[cell_id] = traffic_bytes

            cell_prb[cell_id] = summarize_prb(cell_series)

            if local_grid_start is not None:
                cell_status[cell_id] = build_status_string(
                    cell_series,
                    local_grid_start,
                    config.interval_minutes,
                    n_intervals,
                )

            if not runs_takes_mapping:
                if runs_accepts_site_id:
                    site_id = cells[cell_id].site_id if cell_id in cells else ""
                    cell_runs.extend(
                        find_cell_runs(
                            cell_series,
                            config.interval_minutes,
                            config.min_consecutive_down,
                            site_id=site_id,
                        )
                    )
                else:
                    cell_runs.extend(
                        find_cell_runs(cell_series, config.interval_minutes, config.min_consecutive_down)
                    )

            finding = evaluate_sleeping_cell(
                cell_id=cell_id,
                series=cell_series,
                cell_traffic_bytes=traffic_bytes,
                cell_meta=cells.get(cell_id),
                config=config,
            )
            if finding is not None:
                sleeping_cells.append(finding)

        result_queue.put(
            (
                "ok",
                worker_id,
                {
                    "rows_read": stats["rows_read"],
                    "clean_count": clean_count,
                    "late_rows": stats["late_rows"],
                    "dedupe_done_ts": dedupe_done_ts,
                    "local_grid_start": local_grid_start,
                    "cell_traffic": cell_traffic,
                    "cell_prb": cell_prb,
                    "cell_status": cell_status,
                    "cell_runs": cell_runs,
                    "sleeping_cells": sleeping_cells,
                },
            )
        )
    except BaseException:
        result_queue.put(("error", worker_id, traceback.format_exc()))


def _iter_readings_with_vendors(kpi_path: str | Path, vendor_by_cell: dict[str, str]) -> Iterator[Reading]:
    """Call ingest.iter_readings, passing vendor_by_cell when supported by its signature."""
    sig = inspect.signature(iter_readings)
    if "vendor_by_cell" in sig.parameters or len(sig.parameters) >= 2:
        return iter_readings(kpi_path, vendor_by_cell)
    return iter_readings(kpi_path)


def _put_with_liveness(q: Any, item: Any, proc: Any) -> None:
    """Put an item on a bounded queue without hanging if the worker dies."""
    while True:
        try:
            q.put(item, timeout=0.25)
            return
        except queue.Full:
            if not proc.is_alive():
                raise RuntimeError(f"Worker process {proc.pid} exited unexpectedly while streaming")


def _load_optional_config(config_path: str | Path | None) -> Config:
    if config_path is None:
        return Config()
    path = Path(config_path)
    if path.is_file():
        return load_config(path)
    if path == Path("config.yaml"):
        return Config()
    raise FileNotFoundError(f"Config file not found: {path}")


def _write_json(path: Path, payload: Any) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)


def run_pipeline(
    kpi_path: str | Path = "data/raw/kpi_5min.csv",
    cells_path: str | Path | None = "data/raw/cells.csv",
    maintenance_path: str | Path | None = "data/raw/maintenance.csv",
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    workers: int | None = None,
    queue_maxsize: int = 64,
    batch_size: int = 256,
) -> PipelineResult:
    """Execute the streaming NOC pipeline and write all contract outputs."""
    config = _load_optional_config(config_path)
    n_workers = workers if workers is not None else config.workers
    if n_workers < 1:
        raise ValueError(f"workers must be >= 1, got {n_workers}")
    if queue_maxsize < 1:
        raise ValueError(f"queue_maxsize must be >= 1, got {queue_maxsize}")
    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}")

    cells: dict[str, Cell] = {}
    if cells_path is not None and Path(cells_path).is_file():
        cells = load_cells(cells_path)
    elif cells_path is not None and Path(cells_path) != Path("data/raw/cells.csv"):
        cells = load_cells(cells_path)

    windows_by_site: dict[str, list[Any]] = {}
    if maintenance_path is not None and Path(maintenance_path).is_file():
        windows_by_site = load_windows(maintenance_path)
    elif maintenance_path is not None and Path(maintenance_path) != Path("data/raw/maintenance.csv"):
        windows_by_site = load_windows(maintenance_path)

    src_dir = str(Path(__file__).resolve().parents[1])
    existing_pp = os.environ.get("PYTHONPATH", "")
    pp_parts = [p for p in existing_pp.split(os.pathsep) if p] if existing_pp else []
    if src_dir not in pp_parts:
        os.environ["PYTHONPATH"] = os.pathsep.join([src_dir, *pp_parts]) if pp_parts else src_dir

    ctx = multiprocessing.get_context()
    in_queues = [ctx.Queue(maxsize=queue_maxsize) for _ in range(n_workers)]
    result_queue = ctx.Queue()

    t_start = time.perf_counter()
    processes = [
        ctx.Process(
            target=_worker_main,
            args=(wid, in_queues[wid], result_queue, cells, config),
        )
        for wid in range(n_workers)
    ]

    for proc in processes:
        proc.start()

    vendor_by_cell = {cid: cell.vendor for cid, cell in cells.items()}
    partials: list[dict[str, Any]] = []
    try:
        buffers: list[list[Reading]] = [[] for _ in range(n_workers)]
        for reading in _iter_readings_with_vendors(kpi_path, vendor_by_cell):
            wid = route_worker(reading.cell_id, n_workers)
            buf = buffers[wid]
            buf.append(reading)
            if len(buf) >= batch_size:
                _put_with_liveness(in_queues[wid], buf, processes[wid])
                buffers[wid] = []

        for wid, buf in enumerate(buffers):
            if buf:
                _put_with_liveness(in_queues[wid], buf, processes[wid])
            _put_with_liveness(in_queues[wid], None, processes[wid])

        errors: list[tuple[int, str]] = []
        for _ in range(n_workers):
            status, wid, payload = result_queue.get()
            if status == "error":
                errors.append((wid, str(payload)))
            else:
                partials.append(payload)

        if errors:
            detail = "\n".join(f"Worker {wid}:\n{err}" for wid, err in errors)
            raise RuntimeError(f"Pipeline worker(s) failed:\n{detail}")
    except BaseException:
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
        raise
    finally:
        for proc in processes:
            proc.join(timeout=5)
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=2)
        for q in in_queues:
            q.close()
            q.join_thread()
        result_queue.close()
        result_queue.join_thread()

    dedupe_done_ts = max((p["dedupe_done_ts"] for p in partials), default=t_start)
    dedupe_seconds = max(0.0, dedupe_done_ts - t_start)

    rows_read = sum(p["rows_read"] for p in partials)
    clean_readings = sum(p["clean_count"] for p in partials)
    duplicates_removed = rows_read - clean_readings
    late_rows = sum(p["late_rows"] for p in partials)

    merged_traffic: dict[str, int] = {}
    merged_prb: dict[str, tuple[float, int, int]] = {}
    merged_sleeping: list[dict[str, Any]] = []
    all_runs: list[Any] = []

    grid_starts = [p["local_grid_start"] for p in partials if p["local_grid_start"] is not None]
    global_grid_start = min(grid_starts) if grid_starts else None
    n_intervals = grid_interval_count(config.interval_minutes)
    merged_status: dict[str, str] = {}

    for partial in partials:
        merged_traffic.update(partial["cell_traffic"])
        merged_prb.update(partial["cell_prb"])
        merged_sleeping.extend(partial["sleeping_cells"])
        all_runs.extend(partial["cell_runs"])

        local_start = partial["local_grid_start"]
        if local_start is not None and global_grid_start is not None:
            for cell_id, status_str in partial["cell_status"].items():
                merged_status[cell_id] = align_status_string(
                    status_str,
                    local_start,
                    global_grid_start,
                    config.interval_minutes,
                    n_intervals,
                )

    traffic_per_cell = {cid: merged_traffic[cid] for cid in sorted(merged_traffic)}
    prb_summary = merge_prb_summaries(merged_prb)
    missing_prb_readings = sum(stats[2] for stats in merged_prb.values())
    status_matrix = {cid: merged_status[cid] for cid in sorted(merged_status)}
    sleeping_cells = sorted(merged_sleeping, key=lambda item: item["cell_id"])

    utc_min = datetime.min.replace(tzinfo=timezone.utc)
    all_runs.sort(
        key=lambda run: (
            getattr(run, "site_id", ""),
            getattr(run, "cell_id", ""),
            getattr(run, "start", utc_min),
            getattr(run, "end_exclusive", getattr(run, "end", utc_min)),
        )
    )
    raw_incidents = _consolidate_runs(all_runs, cells)
    classified_incidents = [
        classify(incident, windows_by_site.get(incident.site_id, []))
        for incident in raw_incidents
    ]
    classified_incidents.sort(
        key=lambda inc: (inc.start, inc.end, inc.site_id, inc.cell_ids, inc.incident_id)
    )

    total_traffic_bytes = sum(traffic_per_cell.values())
    total_traffic_gb = total_traffic_bytes / config.bytes_per_gb if config.bytes_per_gb else 0.0
    total_seconds = max(0.0, time.perf_counter() - t_start)

    clean_summary: dict[str, Any] = {
        "rows_read": rows_read,
        "clean_readings": clean_readings,
        "duplicates_removed": duplicates_removed,
        "late_rows": late_rows,
        "dedupe_seconds": round(dedupe_seconds, 6),
        "total_seconds": round(total_seconds, 6),
        "missing_prb_readings": missing_prb_readings,
        "workers": n_workers,
    }

    evaluation = build_evaluation(
        clean_summary=clean_summary,
        traffic_per_cell=traffic_per_cell,
        prb_summary=prb_summary,
        status_matrix=status_matrix,
        incidents=classified_incidents,
        sleeping_cells=sleeping_cells,
        config=config,
    )

    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    _write_json(out_path / "clean_summary.json", clean_summary)
    _write_json(out_path / "traffic_per_cell.json", traffic_per_cell)
    _write_json(out_path / "prb_summary.json", prb_summary)
    _write_json(out_path / "status_matrix.json", status_matrix)
    _write_json(out_path / "incidents.json", serialize_incidents(classified_incidents))
    _write_json(out_path / "sleeping_cells.json", sleeping_cells)
    _write_json(out_path / "evaluation.json", evaluation)

    return PipelineResult(
        clean_summary=clean_summary,
        traffic_per_cell=traffic_per_cell,
        prb_summary=prb_summary,
        status_matrix=status_matrix,
        incidents=classified_incidents,
        sleeping_cells=sleeping_cells,
        evaluation=evaluation,
        total_traffic_gb=total_traffic_gb,
        total_seconds=total_seconds,
    )
