"""Streaming multiprocessing NOC KPI pipeline."""

from __future__ import annotations

import argparse
import inspect
import json
import multiprocessing
import os
import queue
import sys
import time
import traceback
import zlib
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence

import yaml

from .config import Config, load_config
from .dedupe import resolve_duplicates
from .incidents import consolidate, find_cell_runs
from .ingest import iter_readings, load_cells, load_windows
from .late import merge_late_rows, read_clean_series, write_clean_series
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

        clean_series_out: dict[str, list[Reading]] = {
            cid: series_by_cell[cid] for cid in sorted(series_by_cell)
        }
        del series_by_cell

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
                    "cell_series": clean_series_out,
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
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)


def _read_json(path: Path, default: Any = None) -> Any:
    if not path.is_file():
        return default
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _load_change_request_min_consecutive(
    config_path: str | Path | None, fallback: int
) -> int:
    """Return rules.change_request.min_consecutive_down from config.yaml if present."""
    if config_path is None:
        return fallback
    path = Path(config_path)
    if not path.is_file():
        return fallback
    with open(path, "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}
    rules = raw.get("rules") or {}
    cr = rules.get("change_request") or {}
    if "min_consecutive_down" in cr:
        return int(cr["min_consecutive_down"])
    return fallback


def _parse_iso_utc(text: str) -> datetime:
    value = str(text).strip()
    if value.endswith("Z") or value.endswith("z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _fmt_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class _PersistedRun:
    """Lightweight run container compatible with incidents.consolidate."""

    site_id: str
    cell_id: str
    start: datetime
    end_exclusive: datetime
    n_intervals: int
    evidence: tuple[tuple[datetime, int], ...]


def _serialize_run(run: Any) -> dict[str, Any]:
    end_dt = getattr(run, "end_exclusive", getattr(run, "end", None))
    return {
        "site_id": str(getattr(run, "site_id", "")),
        "cell_id": str(getattr(run, "cell_id", "")),
        "start": _fmt_iso_utc(run.start),
        "end_exclusive": _fmt_iso_utc(end_dt),
        "n_intervals": int(getattr(run, "n_intervals", len(getattr(run, "evidence", ())))),
        "evidence": [
            [_fmt_iso_utc(ts), int(avail)] for ts, avail in getattr(run, "evidence", ())
        ],
    }


def _deserialize_run(payload: dict[str, Any]) -> _PersistedRun:
    return _PersistedRun(
        site_id=str(payload["site_id"]),
        cell_id=str(payload["cell_id"]),
        start=_parse_iso_utc(payload["start"]),
        end_exclusive=_parse_iso_utc(payload["end_exclusive"]),
        n_intervals=int(payload["n_intervals"]),
        evidence=tuple((_parse_iso_utc(ts), int(avail)) for ts, avail in payload.get("evidence", ())),
    )


def _serialize_incident(inc: Incident) -> dict[str, Any]:
    return {
        "incident_id": inc.incident_id,
        "site_id": inc.site_id,
        "cell_ids": list(inc.cell_ids),
        "start": _fmt_iso_utc(inc.start),
        "end": _fmt_iso_utc(inc.end),
        "duration_min": inc.duration_min,
        "classification": inc.classification,
        "n_cells": inc.n_cells,
        "evidence": inc.evidence,
        "ticket": inc.ticket,
    }


def _deserialize_incident(payload: dict[str, Any]) -> Incident:
    return Incident(
        incident_id=str(payload["incident_id"]),
        site_id=str(payload["site_id"]),
        cell_ids=tuple(payload["cell_ids"]),
        start=_parse_iso_utc(payload["start"]),
        end=_parse_iso_utc(payload["end"]),
        duration_min=int(payload["duration_min"]),
        classification=str(payload["classification"]),
        n_cells=int(payload["n_cells"]),
        evidence=list(payload.get("evidence", [])),
        ticket=payload.get("ticket"),
    )


def _group_runs_by_cell(runs: list[Any]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for run in runs:
        cid = str(getattr(run, "cell_id", ""))
        grouped.setdefault(cid, []).append(_serialize_run(run))
    for cid in grouped:
        grouped[cid].sort(key=lambda r: (r["start"], r["end_exclusive"]))
    return {cid: grouped[cid] for cid in sorted(grouped)}


def _group_incidents_by_site(incidents: list[Incident]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for inc in incidents:
        grouped.setdefault(inc.site_id, []).append(_serialize_incident(inc))
    return {sid: grouped[sid] for sid in sorted(grouped)}


def _dirty_worker_main(
    worker_id: int,
    in_queue: Any,
    result_queue: Any,
    cells: dict[str, Cell],
    config: Config,
    global_grid_start: datetime | None,
    min_consecutive_down: int,
) -> None:
    """Recompute traffic, PRB, status string, and down runs ONLY for dirty cells."""
    try:
        items: list[tuple[str, list[Reading]]] = []
        while True:
            batch = in_queue.get()
            if batch is None:
                break
            items.extend(batch)

        runs_takes_mapping = _find_runs_takes_mapping()
        runs_accepts_site_id = "site_id" in inspect.signature(find_cell_runs).parameters
        n_intervals = grid_interval_count(config.interval_minutes)

        cell_traffic: dict[str, int] = {}
        cell_prb: dict[str, tuple[float, int, int]] = {}
        cell_status: dict[str, str] = {}
        runs_by_cell: dict[str, list[dict[str, Any]]] = {}

        if runs_takes_mapping and items:
            mapping = {cid: series for cid, series in items}
            for run in find_cell_runs(mapping, config.interval_minutes, min_consecutive_down):
                runs_by_cell.setdefault(run.cell_id, []).append(_serialize_run(run))

        for cell_id, cell_series in sorted(items, key=lambda pair: pair[0]):
            cell_traffic[cell_id] = int(sum(compute_traffic(cell_series)))
            cell_prb[cell_id] = summarize_prb(cell_series)
            if global_grid_start is not None:
                cell_status[cell_id] = build_status_string(
                    cell_series,
                    global_grid_start,
                    config.interval_minutes,
                    n_intervals,
                )
            if not runs_takes_mapping:
                if runs_accepts_site_id:
                    site_id = cells[cell_id].site_id if cell_id in cells else ""
                    found = find_cell_runs(
                        cell_series,
                        config.interval_minutes,
                        min_consecutive_down,
                        site_id=site_id,
                    )
                else:
                    found = find_cell_runs(
                        cell_series, config.interval_minutes, min_consecutive_down
                    )
                runs_by_cell[cell_id] = [_serialize_run(r) for r in found]

        result_queue.put(
            (
                "ok",
                worker_id,
                {
                    "cell_traffic": cell_traffic,
                    "cell_prb": cell_prb,
                    "cell_status": cell_status,
                    "runs_by_cell": runs_by_cell,
                },
            )
        )
    except BaseException:
        result_queue.put(("error", worker_id, traceback.format_exc()))


def _run_dirty_cells_recompute(
    dirty_series: dict[str, list[Reading]],
    cells: dict[str, Cell],
    config: Config,
    global_grid_start: datetime | None,
    min_consecutive_down: int,
    n_workers: int,
    queue_maxsize: int,
) -> dict[str, Any]:
    """Recompute traffic, PRB, status string, and down runs across workers for dirty cells only."""
    if not dirty_series:
        return {
            "cell_traffic": {},
            "cell_prb": {},
            "cell_status": {},
            "runs_by_cell": {},
        }

    ctx = multiprocessing.get_context()
    in_queues = [ctx.Queue(maxsize=queue_maxsize) for _ in range(n_workers)]
    result_queue = ctx.Queue()
    processes = [
        ctx.Process(
            target=_dirty_worker_main,
            args=(
                wid,
                in_queues[wid],
                result_queue,
                cells,
                config,
                global_grid_start,
                min_consecutive_down,
            ),
        )
        for wid in range(n_workers)
    ]
    for proc in processes:
        proc.start()

    partials: list[dict[str, Any]] = []
    try:
        buckets: list[list[tuple[str, list[Reading]]]] = [[] for _ in range(n_workers)]
        for cell_id in sorted(dirty_series):
            wid = route_worker(cell_id, n_workers)
            buckets[wid].append((cell_id, dirty_series[cell_id]))

        for wid, batch in enumerate(buckets):
            if batch:
                _put_with_liveness(in_queues[wid], batch, processes[wid])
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
            raise RuntimeError(f"Late recompute worker(s) failed:\n{detail}")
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

    merged: dict[str, Any] = {
        "cell_traffic": {},
        "cell_prb": {},
        "cell_status": {},
        "runs_by_cell": {},
    }
    for partial in partials:
        merged["cell_traffic"].update(partial["cell_traffic"])
        merged["cell_prb"].update(partial["cell_prb"])
        merged["cell_status"].update(partial["cell_status"])
        merged["runs_by_cell"].update(partial["runs_by_cell"])
    return merged


def run_pipeline(
    kpi_path: str | Path = "data/raw/kpi_5min.csv",
    cells_path: str | Path | None = "data/raw/cells.csv",
    maintenance_path: str | Path | None = "data/raw/maintenance.csv",
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    workers: int | None = None,
    queue_maxsize: int = 64,
    batch_size: int = 256,
    late_path: str | Path | None = None,
    min_consecutive_down: int | None = None,
) -> PipelineResult:
    """Execute the streaming NOC pipeline, or incrementally merge --late rows when given."""
    if late_path is not None:
        return apply_late_rows(
            late_path=late_path,
            cells_path=cells_path,
            maintenance_path=maintenance_path,
            output_dir=output_dir,
            config_path=config_path,
            workers=workers,
            queue_maxsize=queue_maxsize,
            min_consecutive_down=min_consecutive_down,
        )

    config = _load_optional_config(config_path)
    if min_consecutive_down is not None:
        config = replace(config, min_consecutive_down=int(min_consecutive_down))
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

    merged_series: dict[str, list[Reading]] = {}
    merged_traffic: dict[str, int] = {}
    merged_prb: dict[str, tuple[float, int, int]] = {}
    merged_sleeping: list[dict[str, Any]] = []
    all_runs: list[Any] = []

    grid_starts = [p["local_grid_start"] for p in partials if p["local_grid_start"] is not None]
    global_grid_start = min(grid_starts) if grid_starts else None
    n_intervals = grid_interval_count(config.interval_minutes)
    merged_status: dict[str, str] = {}

    for partial in partials:
        merged_series.update(partial["cell_series"])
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

    clean_series_by_cell = {cid: merged_series[cid] for cid in sorted(merged_series)}
    del merged_series
    traffic_per_cell = {cid: merged_traffic[cid] for cid in sorted(merged_traffic)}
    prb_by_cell = {cid: merged_prb[cid] for cid in sorted(merged_prb)}
    prb_summary = merge_prb_summaries(prb_by_cell)
    missing_prb_readings = sum(stats[2] for stats in prb_by_cell.values())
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

    serialized_incidents = serialize_incidents(classified_incidents)
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    _write_json(out_path / "clean_summary.json", clean_summary)
    _write_json(out_path / "traffic_per_cell.json", traffic_per_cell)
    _write_json(out_path / "prb_summary.json", prb_summary)
    _write_json(out_path / "status_matrix.json", status_matrix)
    _write_json(out_path / "incidents.json", serialized_incidents)
    _write_json(out_path / "sleeping_cells.json", sleeping_cells)
    _write_json(out_path / "evaluation.json", evaluation)

    # Keep *_baseline.json copies of original baseline outputs.
    _write_json(out_path / "clean_summary_baseline.json", clean_summary)
    _write_json(out_path / "traffic_per_cell_baseline.json", traffic_per_cell)
    _write_json(out_path / "prb_summary_baseline.json", prb_summary)
    _write_json(out_path / "status_matrix_baseline.json", status_matrix)
    _write_json(out_path / "incidents_baseline.json", serialized_incidents)
    _write_json(out_path / "sleeping_cells_baseline.json", sleeping_cells)

    # Persist per-cell deduplicated series, traffic, PRB stats, status, down runs, and site incidents.
    state_dir = out_path / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    write_clean_series(state_dir, clean_series_by_cell)
    _write_json(state_dir / "traffic_by_cell.json", traffic_per_cell)
    _write_json(state_dir / "down_runs.json", _group_runs_by_cell(all_runs))
    _write_json(
        state_dir / "prb_by_cell.json",
        {cid: [float(s), int(c), int(m)] for cid, (s, c, m) in prb_by_cell.items()},
    )
    _write_json(state_dir / "status_by_cell.json", status_matrix)
    _write_json(
        state_dir / "incidents_by_site.json",
        _group_incidents_by_site(classified_incidents),
    )
    _write_json(
        state_dir / "meta.json",
        {
            "global_grid_start": (
                None if global_grid_start is None else _fmt_iso_utc(global_grid_start)
            ),
            "min_consecutive_down": int(config.min_consecutive_down),
            "rows_read": rows_read,
            "clean_readings": clean_readings,
            "duplicates_removed": duplicates_removed,
            "late_rows": late_rows,
            "missing_prb_readings": missing_prb_readings,
            "late_applied": False,
        },
    )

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


def apply_late_rows(
    late_path: str | Path,
    cells_path: str | Path | None = "data/raw/cells.csv",
    maintenance_path: str | Path | None = "data/raw/maintenance.csv",
    output_dir: str | Path = "data/output",
    config_path: str | Path | None = "config.yaml",
    workers: int | None = None,
    queue_maxsize: int = 64,
    min_consecutive_down: int | None = None,
) -> PipelineResult:
    """Incrementally merge late rows into saved state, recomputing ONLY dirty cells/sites."""
    config = _load_optional_config(config_path)
    n_workers = workers if workers is not None else config.workers
    if n_workers < 1:
        raise ValueError(f"workers must be >= 1, got {n_workers}")
    if queue_maxsize < 1:
        raise ValueError(f"queue_maxsize must be >= 1, got {queue_maxsize}")

    target_min_consecutive = (
        int(min_consecutive_down)
        if min_consecutive_down is not None
        else _load_change_request_min_consecutive(
            config_path, fallback=config.min_consecutive_down
        )
    )

    out_path = Path(output_dir)
    state_dir = out_path / "state"
    if not (state_dir / "clean_series.json").is_file():
        raise FileNotFoundError(
            f"Missing persisted pipeline state at {state_dir}; run main pipeline first."
        )

    t_start = time.perf_counter()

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

    vendor_by_cell = {cid: cell.vendor for cid, cell in cells.items()}
    late_readings = list(_iter_readings_with_vendors(late_path, vendor_by_cell))
    late_rows_read = len(late_readings)

    merge_result = merge_late_rows(state_dir, late_readings)
    dedupe_seconds = max(0.0, time.perf_counter() - t_start)

    dirty_cell_ids = list(merge_result.dirty_cell_ids)
    dirty_set = set(dirty_cell_ids)

    saved_series = read_clean_series(state_dir)
    for cid, series in merge_result.series.items():
        saved_series[cid] = series
    merged_full_series = {cid: saved_series[cid] for cid in sorted(saved_series)}

    traffic_by_cell: dict[str, int] = {
        k: int(v) for k, v in _read_json(state_dir / "traffic_by_cell.json", {}).items()
    }
    raw_prb_by_cell: dict[str, list[Any]] = _read_json(state_dir / "prb_by_cell.json", {})
    prb_by_cell: dict[str, tuple[float, int, int]] = {
        cid: (float(vals[0]), int(vals[1]), int(vals[2]))
        for cid, vals in raw_prb_by_cell.items()
    }
    status_by_cell: dict[str, str] = dict(_read_json(state_dir / "status_by_cell.json", {}))
    raw_runs_by_cell: dict[str, list[dict[str, Any]]] = _read_json(
        state_dir / "down_runs.json", {}
    )
    runs_by_cell: dict[str, list[_PersistedRun]] = {
        cid: [_deserialize_run(item) for item in items]
        for cid, items in raw_runs_by_cell.items()
    }
    raw_incidents_by_site: dict[str, list[dict[str, Any]]] = _read_json(
        state_dir / "incidents_by_site.json", {}
    )
    incidents_by_site: dict[str, list[Incident]] = {
        sid: [_deserialize_incident(item) for item in items]
        for sid, items in raw_incidents_by_site.items()
    }
    meta: dict[str, Any] = _read_json(state_dir / "meta.json", {})

    saved_grid_str = meta.get("global_grid_start")
    global_grid_start = _parse_iso_utc(saved_grid_str) if saved_grid_str else None
    n_intervals = grid_interval_count(config.interval_minutes)

    dirty_min_ts: datetime | None = None
    for cid in dirty_cell_ids:
        cell_series = merge_result.series[cid]
        if cell_series:
            ts0 = cell_series[0].ts
            if dirty_min_ts is None or ts0 < dirty_min_ts:
                dirty_min_ts = ts0

    if dirty_min_ts is not None:
        candidate_start = day_start_utc(dirty_min_ts)
        if global_grid_start is None:
            global_grid_start = candidate_start
        elif candidate_start < global_grid_start:
            for cid, status_str in list(status_by_cell.items()):
                status_by_cell[cid] = align_status_string(
                    status_str,
                    global_grid_start,
                    candidate_start,
                    config.interval_minutes,
                    n_intervals,
                )
            global_grid_start = candidate_start

    # Recompute traffic, PRB, status string, and down runs ONLY for dirty cells.
    dirty_recomputed = _run_dirty_cells_recompute(
        dirty_series=merge_result.series,
        cells=cells,
        config=config,
        global_grid_start=global_grid_start,
        min_consecutive_down=target_min_consecutive,
        n_workers=n_workers,
        queue_maxsize=queue_maxsize,
    )

    affected_sites: set[str] = set()
    for cid in dirty_cell_ids:
        traffic_by_cell[cid] = int(dirty_recomputed["cell_traffic"][cid])
        prb_by_cell[cid] = tuple(dirty_recomputed["cell_prb"][cid])
        if cid in dirty_recomputed["cell_status"]:
            status_by_cell[cid] = dirty_recomputed["cell_status"][cid]
        runs_by_cell[cid] = [
            _deserialize_run(item)
            for item in dirty_recomputed["runs_by_cell"].get(cid, [])
        ]
        if cid in cells:
            affected_sites.add(cells[cid].site_id)

    # For clean cells, reuse persisted runs; drop runs shorter than target_min_consecutive if stricter.
    for cid in sorted(runs_by_cell):
        if cid in dirty_set:
            continue
        existing_runs = runs_by_cell[cid]
        filtered = [r for r in existing_runs if r.n_intervals >= target_min_consecutive]
        if len(filtered) != len(existing_runs):
            runs_by_cell[cid] = filtered
            if cid in cells:
                affected_sites.add(cells[cid].site_id)

    # Re-consolidate and classify ONLY for affected sites.
    if affected_sites:
        runs_by_affected_site: dict[str, list[_PersistedRun]] = {sid: [] for sid in affected_sites}
        for cid, cell_runs in runs_by_cell.items():
            site_id = cells[cid].site_id if cid in cells else (cell_runs[0].site_id if cell_runs else "")
            if site_id in affected_sites:
                runs_by_affected_site[site_id].extend(cell_runs)

        for site_id in sorted(affected_sites):
            site_runs = runs_by_affected_site[site_id]
            if not site_runs:
                incidents_by_site.pop(site_id, None)
                continue
            site_incidents = _consolidate_runs(site_runs, cells)
            incidents_by_site[site_id] = [
                classify(inc, windows_by_site.get(site_id, []))
                for inc in site_incidents
            ]

    all_incidents: list[Incident] = []
    for site_id in sorted(incidents_by_site):
        all_incidents.extend(incidents_by_site[site_id])
    all_incidents.sort(key=lambda inc: (inc.start, inc.site_id))
    classified_incidents = [
        replace(inc, incident_id=f"INC-{idx:04d}")
        for idx, inc in enumerate(all_incidents, start=1)
    ]

    traffic_per_cell = {cid: traffic_by_cell[cid] for cid in sorted(traffic_by_cell)}
    prb_by_cell = {cid: prb_by_cell[cid] for cid in sorted(prb_by_cell)}
    prb_summary = merge_prb_summaries(prb_by_cell)
    missing_prb_readings = sum(stats[2] for stats in prb_by_cell.values())
    status_matrix = {cid: status_by_cell[cid] for cid in sorted(status_by_cell)}

    rows_read = int(meta.get("rows_read", 0)) + late_rows_read
    clean_readings = sum(len(s) for s in merged_full_series.values())
    duplicates_removed = rows_read - clean_readings
    late_rows = int(meta.get("late_rows", 0)) + late_rows_read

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

    existing_sleeping = _read_json(out_path / "sleeping_cells.json", [])
    sleeping_cells = existing_sleeping if isinstance(existing_sleeping, list) else []

    evaluation = build_evaluation(
        clean_summary=clean_summary,
        traffic_per_cell=traffic_per_cell,
        prb_summary=prb_summary,
        status_matrix=status_matrix,
        incidents=classified_incidents,
        sleeping_cells=sleeping_cells,
        config=config,
    )

    serialized_incidents = serialize_incidents(classified_incidents)
    _write_json(out_path / "clean_summary.json", clean_summary)
    _write_json(out_path / "traffic_per_cell.json", traffic_per_cell)
    _write_json(out_path / "prb_summary.json", prb_summary)
    _write_json(out_path / "status_matrix.json", status_matrix)
    _write_json(out_path / "incidents.json", serialized_incidents)

    # Persist updated incremental state under output_dir/state/ without altering *_baseline.json.
    write_clean_series(state_dir, merged_full_series)
    _write_json(state_dir / "traffic_by_cell.json", traffic_per_cell)
    _write_json(
        state_dir / "down_runs.json",
        {
            cid: [_serialize_run(r) for r in runs_by_cell[cid]]
            for cid in sorted(runs_by_cell)
            if runs_by_cell[cid]
        },
    )
    _write_json(
        state_dir / "prb_by_cell.json",
        {cid: [float(s), int(c), int(m)] for cid, (s, c, m) in prb_by_cell.items()},
    )
    _write_json(state_dir / "status_by_cell.json", status_matrix)
    _write_json(
        state_dir / "incidents_by_site.json",
        _group_incidents_by_site(classified_incidents),
    )
    _write_json(
        state_dir / "meta.json",
        {
            "global_grid_start": (
                None if global_grid_start is None else _fmt_iso_utc(global_grid_start)
            ),
            "min_consecutive_down": target_min_consecutive,
            "rows_read": rows_read,
            "clean_readings": clean_readings,
            "duplicates_removed": duplicates_removed,
            "late_rows": late_rows,
            "missing_prb_readings": missing_prb_readings,
            "late_applied": True,
            "dirty_cells": len(dirty_cell_ids),
            "affected_sites": len(affected_sites),
        },
    )

    if (out_path / "evaluation_baseline.json").is_file():
        from .evaluation import build_evaluation as _build_eval_report

        evaluation = _build_eval_report(
            output_dir=out_path,
            config_path=config_path,
            change_request=True,
            cells_path=cells_path or "data/raw/cells.csv",
            maintenance_path=maintenance_path or "data/raw/maintenance.csv",
        )
    else:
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


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point supporting baseline runs and incremental --late updates."""
    parser = argparse.ArgumentParser(description="Run or incrementally update the NOC KPI pipeline.")
    parser.add_argument("--workers", type=int, default=None, help="Number of worker processes.")
    parser.add_argument("--kpi", default="data/raw/kpi_5min.csv", help="Path to baseline kpi_5min.csv.")
    parser.add_argument("--cells", default="data/raw/cells.csv", help="Path to cells.csv.")
    parser.add_argument(
        "--maintenance",
        default="data/raw/maintenance.csv",
        help="Path to maintenance.csv.",
    )
    parser.add_argument("--output-dir", default="data/output", help="Output directory.")
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml.")
    parser.add_argument(
        "--late",
        default=None,
        help="Optional late-rows CSV (e.g. data/raw/kpi_late.csv) to merge incrementally.",
    )
    parser.add_argument(
        "--min-consecutive-down",
        type=int,
        default=None,
        help="Override min_consecutive_down threshold.",
    )
    args = parser.parse_args(argv)

    result = run_pipeline(
        kpi_path=args.kpi,
        cells_path=args.cells,
        maintenance_path=args.maintenance,
        output_dir=args.output_dir,
        config_path=args.config,
        workers=args.workers,
        late_path=args.late,
        min_consecutive_down=args.min_consecutive_down,
    )
    unplanned = sum(1 for inc in result.incidents if inc.classification == "UNPLANNED")
    print(
        f"workers={result.clean_summary['workers']} "
        f"rows_read={result.clean_summary['rows_read']} "
        f"clean_readings={result.clean_summary['clean_readings']} "
        f"duplicates_removed={result.clean_summary['duplicates_removed']} "
        f"total_traffic_gb={result.total_traffic_gb:.6f} "
        f"mean_prb={result.prb_summary['mean']:.6f} "
        f"incidents={len(result.incidents)} "
        f"unplanned={unplanned}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
