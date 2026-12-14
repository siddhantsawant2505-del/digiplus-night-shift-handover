"""Metric computations, status matrix, sleeping-cell detection, and serialization."""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

from .models import Cell, Incident, Reading

HOURS_IN_GRID = 48


def format_utc(dt: datetime) -> str:
    """Format an aware datetime as an ISO-8601 UTC string ending in 'Z'."""
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.isoformat().replace("+00:00", "Z")


def serialize_json_value(value: Any) -> Any:
    """Recursively convert dataclasses, datetimes, and tuples into JSON-safe values."""
    if isinstance(value, datetime):
        return format_utc(value)
    if is_dataclass(value) and not isinstance(value, type):
        return serialize_json_value(asdict(value))
    if isinstance(value, dict):
        return {str(k): serialize_json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [serialize_json_value(item) for item in value]
    return value


def serialize_incidents(incidents: Iterable[Incident]) -> list[dict[str, Any]]:
    """Convert Incident objects into JSON-serializable dicts."""
    return [serialize_json_value(incident) for incident in incidents]


def grid_interval_count(interval_minutes: int) -> int:
    """Return the number of intervals in the 48-hour status grid."""
    if interval_minutes <= 0:
        raise ValueError(f"interval_minutes must be positive, got {interval_minutes}")
    return (HOURS_IN_GRID * 60) // interval_minutes


def day_start_utc(ts: datetime) -> datetime:
    """Snap a UTC timestamp down to 00:00:00Z of its UTC date."""
    utc_ts = ts.astimezone(timezone.utc)
    return utc_ts.replace(hour=0, minute=0, second=0, microsecond=0)


def summarize_prb(readings: Iterable[Reading]) -> tuple[float, int, int]:
    """Compute (sum, count, missing_count) for prb_util, ignoring None."""
    prb_sum = 0.0
    prb_count = 0
    missing_count = 0
    for reading in readings:
        if reading.prb_util is None:
            missing_count += 1
        else:
            prb_sum += float(reading.prb_util)
            prb_count += 1
    return prb_sum, prb_count, missing_count


def merge_prb_summaries(per_cell: dict[str, tuple[float, int, int]]) -> dict[str, float | int]:
    """Merge per-cell PRB stats in sorted cell_id order for deterministic float sums."""
    total_sum = 0.0
    total_count = 0
    for cell_id in sorted(per_cell):
        cell_sum, cell_count, _ = per_cell[cell_id]
        total_sum += cell_sum
        total_count += cell_count
    mean = total_sum / total_count if total_count > 0 else 0.0
    return {
        "sum": total_sum,
        "count": total_count,
        "mean": mean,
    }


def classify_availability(avail_sec: int, interval_seconds: int) -> str:
    """Map avail_sec for a present reading to U (up), D (down), or P (partial)."""
    if avail_sec <= 0:
        return "D"
    if avail_sec >= interval_seconds:
        return "U"
    return "P"


def build_status_string(
    series: list[Reading],
    grid_start: datetime,
    interval_minutes: int = 5,
    total_intervals: int | None = None,
) -> str:
    """Build a 48h status string ('U', 'D', 'M', 'P') for one cell's sorted series."""
    n_intervals = total_intervals if total_intervals is not None else grid_interval_count(interval_minutes)
    step_seconds = interval_minutes * 60
    chars = ["M"] * n_intervals
    base = grid_start.astimezone(timezone.utc)
    for reading in series:
        delta_sec = (reading.ts.astimezone(timezone.utc) - base).total_seconds()
        idx = int(round(delta_sec / step_seconds))
        if 0 <= idx < n_intervals and abs(delta_sec - idx * step_seconds) < 1e-6:
            chars[idx] = classify_availability(reading.avail_sec, step_seconds)
    return "".join(chars)


def align_status_string(
    status: str,
    local_start: datetime,
    global_start: datetime,
    interval_minutes: int = 5,
    total_intervals: int | None = None,
) -> str:
    """Shift a worker-built status string if its local_start differs from global_start."""
    n_intervals = total_intervals if total_intervals is not None else grid_interval_count(interval_minutes)
    if local_start == global_start and len(status) == n_intervals:
        return status
    step_seconds = interval_minutes * 60
    offset = int(round((local_start.astimezone(timezone.utc) - global_start.astimezone(timezone.utc)).total_seconds() / step_seconds))
    chars = ["M"] * n_intervals
    for i, ch in enumerate(status):
        target = i + offset
        if 0 <= target < n_intervals:
            chars[target] = ch
    return "".join(chars)


def _is_decommissioned(cell_meta: Cell | None, last_ts: datetime) -> bool:
    if cell_meta is None:
        return False
    if cell_meta.status.strip().lower() in {"decommissioned", "retired", "inactive"}:
        return True
    if cell_meta.decommissioned_at is not None and last_ts >= cell_meta.decommissioned_at:
        return True
    return False


def evaluate_sleeping_cell(
    cell_id: str,
    series: list[Reading],
    cell_traffic_bytes: int,
    cell_meta: Cell | None,
    config: Any,
) -> dict[str, Any] | None:
    """Return a sleeping-cell finding dict if the cell meets all thresholds, else None."""
    if not series:
        return None
    if _is_decommissioned(cell_meta, series[-1].ts):
        return None

    thresholds = config.sleeping_cells
    available = [r for r in series if r.avail_sec > 0]
    if len(available) < thresholds.min_intervals:
        return None

    prb_values = [float(r.prb_util) for r in available if r.prb_util is not None]
    if not prb_values:
        return None

    prb_mean = sum(prb_values) / len(prb_values)
    hours = (len(available) * config.interval_minutes) / 60.0
    dl_bytes_per_hour = cell_traffic_bytes / hours if hours > 0 else 0.0
    total_drop_calls = sum(r.drop_calls for r in available)
    total_call_attempts = sum(r.call_attempts for r in available)
    rrc_mean = sum(r.rrc_conn for r in available) / len(available)

    reasons: list[str] = []
    if prb_mean <= thresholds.prb_util_mean_max:
        reasons.append(f"prb_util_mean <= {thresholds.prb_util_mean_max}")
    if dl_bytes_per_hour <= thresholds.dl_bytes_per_hour_max:
        reasons.append(f"dl_bytes_per_hour <= {thresholds.dl_bytes_per_hour_max}")
    if total_drop_calls <= thresholds.max_drop_calls:
        reasons.append(f"drop_calls <= {thresholds.max_drop_calls}")

    if len(reasons) < 3:
        return None

    return {
        "cell_id": cell_id,
        "site_id": cell_meta.site_id if cell_meta is not None else "",
        "reasons": reasons,
        "evidence": {
            "available_intervals": len(available),
            "prb_util_mean": round(prb_mean, 4),
            "dl_bytes_per_hour": round(dl_bytes_per_hour, 2),
            "total_dl_bytes": int(cell_traffic_bytes),
            "drop_calls": int(total_drop_calls),
            "call_attempts": int(total_call_attempts),
            "rrc_conn_mean": round(rrc_mean, 4),
            "window_start": format_utc(available[0].ts),
            "window_end": format_utc(available[-1].ts + timedelta(minutes=config.interval_minutes)),
        },
    }


def build_evaluation(
    clean_summary: dict[str, Any],
    traffic_per_cell: dict[str, int],
    prb_summary: dict[str, float | int],
    status_matrix: dict[str, str],
    incidents: list[Incident],
    sleeping_cells: list[dict[str, Any]],
    config: Any,
) -> dict[str, Any]:
    """Assemble evaluation.json with A1..A5 metrics and A6/A7 marked PENDING."""
    total_traffic_bytes = sum(traffic_per_cell.values())
    total_traffic_gb = total_traffic_bytes / config.bytes_per_gb if config.bytes_per_gb else 0.0
    planned = sum(1 for inc in incidents if inc.classification == "PLANNED")
    unplanned = sum(1 for inc in incidents if inc.classification == "UNPLANNED")

    return {
        "A1": {
            "rows_read": clean_summary["rows_read"],
            "clean_readings": clean_summary["clean_readings"],
            "duplicates_removed": clean_summary["duplicates_removed"],
            "late_rows": clean_summary["late_rows"],
            "dedupe_seconds": clean_summary["dedupe_seconds"],
        },
        "A2": {
            "cells": len(traffic_per_cell),
            "total_traffic_bytes": total_traffic_bytes,
            "total_traffic_gb": total_traffic_gb,
        },
        "A3": {
            "sum": prb_summary["sum"],
            "count": prb_summary["count"],
            "mean": prb_summary["mean"],
        },
        "A4": {
            "cells_in_matrix": len(status_matrix),
            "grid_intervals": grid_interval_count(config.interval_minutes),
            "incidents_total": len(incidents),
        },
        "A5": {
            "planned_incidents": planned,
            "unplanned_incidents": unplanned,
        },
        "A6": "PENDING",
        "A7": "PENDING",
        "sleeping_cells_detected": len(sleeping_cells),
    }
