"""Precision-focused sleeping-cell detector for Day 2 KPI anomalies."""

from __future__ import annotations

import inspect
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import Config, load_config
from .incidents import consolidate, find_cell_runs
from .ingest import iter_readings, load_cells, load_windows
from .models import Cell, Incident, Reading, Window
from .ordering import build_series
from .traffic import compute_traffic
from .dedupe import resolve_duplicates

# Secondary precision guards (kept separate from config.py's strict 4-key schema).
DEFAULT_MAX_RRC_PER_INTERVAL = 1
DEFAULT_MAX_RRC_MEAN = 0.5
DEFAULT_DAY1_MIN_BYTES_PER_HOUR = 100_000_000  # 100 MB/h in matching Day 1 slots
DEFAULT_DAY1_MIN_RRC_MEAN = 5.0
DEFAULT_SIBLING_MIN_BYTES_PER_HOUR = 100_000_000  # 100 MB/h across active siblings
DEFAULT_SIBLING_MIN_RRC_MEAN = 5.0


@dataclass(frozen=True)
class SleepingAnalysis:
    """Result of sleeping-cell detection, separating confirmed findings from near misses."""

    sleeping_cells: list[dict[str, Any]]
    near_misses: list[dict[str, Any]]


def _fmt_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _day_start_utc(dt: datetime) -> datetime:
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.replace(hour=0, minute=0, second=0, microsecond=0)


def _is_decommissioned(cell: Cell | None) -> bool:
    if cell is None:
        return False
    if cell.status.strip().lower() != "active":
        return True
    return cell.decommissioned_at is not None


def _in_any_window(ts: datetime, step: timedelta, windows: list[Window]) -> bool:
    slot_end = ts + step
    return any(ts < w.end and w.start < slot_end for w in windows)


def _overlaps_down_incident(
    cell_id: str,
    start: datetime,
    end: datetime,
    incidents_by_cell: dict[str, list[Incident]],
) -> bool:
    return any(start < inc.end and inc.start < end for inc in incidents_by_cell.get(cell_id, []))


def _extract_low_runs(
    series: list[Reading],
    traffic: list[int],
    day2_start: datetime,
    day2_end: datetime,
    step: timedelta,
    max_bytes_per_interval: float,
    max_rrc_per_interval: int,
    min_intervals: int,
    windows: list[Window],
) -> list[list[tuple[Reading, int]]]:
    """Find contiguous Day 2 runs where avail_sec > 0, traffic & RRC are near zero, and outside maintenance."""
    runs: list[list[tuple[Reading, int]]] = []
    current: list[tuple[Reading, int]] = []

    def _flush() -> None:
        if len(current) >= min_intervals:
            runs.append(list(current))
        current.clear()

    for reading, dl_bytes in zip(series, traffic):
        if not (day2_start <= reading.ts < day2_end):
            _flush()
            continue

        if _in_any_window(reading.ts, step, windows):
            _flush()
            continue

        is_sleeping_slot = (
            reading.avail_sec > 0
            and dl_bytes <= max_bytes_per_interval
            and reading.rrc_conn <= max_rrc_per_interval
        )
        if not is_sleeping_slot:
            _flush()
            continue

        if current and reading.ts - current[-1][0].ts != step:
            _flush()
        current.append((reading, dl_bytes))

    _flush()
    return runs


def _compute_confidence(
    n_intervals: int,
    avail_pct: float,
    d1_bytes_per_hour: float,
    d2_bytes_per_hour: float,
    d1_rrc_mean: float,
    d2_rrc_mean: float,
    active_siblings: int,
) -> float:
    """Compute a deterministic confidence score in [0.0, 1.0] from signal strength."""
    score = 0.50
    if n_intervals >= 36:
        score += 0.15
    elif n_intervals >= 24:
        score += 0.10
    if avail_pct >= 98.0:
        score += 0.10
    if d2_bytes_per_hour == 0 and d2_rrc_mean == 0:
        score += 0.10
    if d1_bytes_per_hour >= 1_000_000_000 and d1_rrc_mean >= 20.0:
        score += 0.10
    if active_siblings >= 2:
        score += 0.05
    return round(min(score, 0.99), 2)


def analyze_sleeping_cells(
    series_by_cell: dict[str, list[Reading]],
    traffic_by_cell: dict[str, list[int]],
    cells: dict[str, Cell],
    windows_by_site: dict[str, list[Window]],
    incidents: list[Incident],
    config: Config,
) -> SleepingAnalysis:
    """Detect Day 2 sleeping cells and record rejected near-misses."""
    if not series_by_cell:
        return SleepingAnalysis(sleeping_cells=[], near_misses=[])

    step = timedelta(minutes=config.interval_minutes)
    intervals_per_hour = 60.0 / config.interval_minutes
    thresholds = config.sleeping_cells
    max_bytes_per_interval = thresholds.dl_bytes_per_hour_max / intervals_per_hour

    all_first_ts = [s[0].ts for s in series_by_cell.values() if s]
    if not all_first_ts:
        return SleepingAnalysis(sleeping_cells=[], near_misses=[])

    day1_start = _day_start_utc(min(all_first_ts))
    day2_start = day1_start + timedelta(days=1)
    day2_end = day2_start + timedelta(days=1)

    by_cell_ts: dict[str, dict[datetime, tuple[Reading, int]]] = {}
    for cell_id, series in series_by_cell.items():
        tr = traffic_by_cell[cell_id]
        by_cell_ts[cell_id] = {r.ts: (r, b) for r, b in zip(series, tr)}

    site_cells: dict[str, list[str]] = defaultdict(list)
    for cell_id, cell in sorted(cells.items()):
        site_cells[cell.site_id].append(cell_id)

    incidents_by_cell: dict[str, list[Incident]] = defaultdict(list)
    for inc in incidents:
        for cid in inc.cell_ids:
            incidents_by_cell[cid].append(inc)

    confirmed: list[dict[str, Any]] = []
    near_misses: list[dict[str, Any]] = []

    for cell_id in sorted(series_by_cell):
        cell_meta = cells.get(cell_id)
        if _is_decommissioned(cell_meta):
            continue

        site_id = cell_meta.site_id if cell_meta is not None else ""
        series = series_by_cell[cell_id]
        traffic = traffic_by_cell[cell_id]
        windows = windows_by_site.get(site_id, [])

        low_runs = _extract_low_runs(
            series=series,
            traffic=traffic,
            day2_start=day2_start,
            day2_end=day2_end,
            step=step,
            max_bytes_per_interval=max_bytes_per_interval,
            max_rrc_per_interval=DEFAULT_MAX_RRC_PER_INTERVAL,
            min_intervals=thresholds.min_intervals,
            windows=windows,
        )
        if not low_runs:
            continue

        # Evaluate longest qualifying run for this cell (deterministic tie-break by start ts).
        low_runs.sort(key=lambda r: (-len(r), r[0][0].ts))
        best_confirmed: dict[str, Any] | None = None
        best_near_miss: dict[str, Any] | None = None

        for run in low_runs:
            n_intervals = len(run)
            run_start = run[0][0].ts
            run_end = run[-1][0].ts + step
            hours = (n_intervals * config.interval_minutes) / 60.0

            if _overlaps_down_incident(cell_id, run_start, run_end, incidents_by_cell):
                continue

            d2_bytes = sum(b for _, b in run)
            d2_bytes_per_hour = d2_bytes / hours if hours > 0 else 0.0
            d2_rrc_mean = sum(r.rrc_conn for r, _ in run) / n_intervals
            drop_calls = sum(r.drop_calls for r, _ in run)
            avail_pct = (sum(r.avail_sec for r, _ in run) / (n_intervals * config.interval_minutes * 60)) * 100.0
            prb_values = [float(r.prb_util) for r, _ in run if r.prb_util is not None]
            prb_mean = (sum(prb_values) / len(prb_values)) if prb_values else None

            if d2_bytes_per_hour > thresholds.dl_bytes_per_hour_max:
                continue
            if d2_rrc_mean > DEFAULT_MAX_RRC_MEAN:
                continue
            if drop_calls > thresholds.max_drop_calls:
                continue
            if prb_mean is not None and prb_mean > thresholds.prb_util_mean_max:
                continue

            # Signal (b): matching Day 1 time-of-day baseline.
            d1_pairs = [
                by_cell_ts[cell_id].get(r.ts - timedelta(days=1))
                for r, _ in run
            ]
            d1_present = [pair for pair in d1_pairs if pair is not None]
            d1_hours = (len(d1_present) * config.interval_minutes) / 60.0
            d1_bytes = sum(b for _, b in d1_present)
            d1_bytes_per_hour = d1_bytes / d1_hours if d1_hours > 0 else 0.0
            d1_rrc_mean = (
                sum(r.rrc_conn for r, _ in d1_present) / len(d1_present) if d1_present else 0.0
            )

            # Signal (d): sibling cells on the same site active in those slots.
            sibling_evidence: list[dict[str, Any]] = []
            active_siblings = 0
            for sib_id in sorted(site_cells.get(site_id, [])):
                if sib_id == cell_id or _is_decommissioned(cells.get(sib_id)):
                    continue
                sib_pairs = [by_cell_ts.get(sib_id, {}).get(r.ts) for r, _ in run]
                sib_present = [pair for pair in sib_pairs if pair is not None and pair[0].avail_sec > 0]
                if not sib_present:
                    continue
                sib_hours = (len(sib_present) * config.interval_minutes) / 60.0
                sib_bytes = sum(b for _, b in sib_present)
                sib_bph = sib_bytes / sib_hours if sib_hours > 0 else 0.0
                sib_rrc = sum(r.rrc_conn for r, _ in sib_present) / len(sib_present)
                sibling_evidence.append(
                    {
                        "cell_id": sib_id,
                        "traffic_bytes": sib_bytes,
                        "traffic_gb": round(sib_bytes / config.bytes_per_gb, 4),
                        "rrc_mean": round(sib_rrc, 2),
                    }
                )
                if sib_bph >= DEFAULT_SIBLING_MIN_BYTES_PER_HOUR and sib_rrc >= DEFAULT_SIBLING_MIN_RRC_MEAN:
                    active_siblings += 1

            time_range = f"{_fmt_utc(run_start)} to {_fmt_utc(run_end)}"

            # Check Day 1 baseline & sibling activity.
            day1_ok = (
                len(d1_present) >= max(1, n_intervals // 2)
                and d1_bytes_per_hour >= DEFAULT_DAY1_MIN_BYTES_PER_HOUR
                and d1_rrc_mean >= DEFAULT_DAY1_MIN_RRC_MEAN
            )
            siblings_ok = active_siblings >= 1

            if not day1_ok or not siblings_ok:
                rejection_parts: list[str] = []
                if not day1_ok:
                    rejection_parts.append(
                        f"Day 1 same-slot baseline too low ({d1_bytes / 1e6:.2f} MB, rrc={d1_rrc_mean:.1f})"
                    )
                if not siblings_ok:
                    rejection_parts.append("No active sibling cells in matching Day 2 slots")
                if best_near_miss is None:
                    best_near_miss = {
                        "cell_id": cell_id,
                        "site_id": site_id,
                        "availability_pct": round(avail_pct, 2),
                        "day1_traffic_bytes": d1_bytes,
                        "day2_traffic_bytes": d2_bytes,
                        "time_range": time_range,
                        "intervals": n_intervals,
                        "reason": "; ".join(rejection_parts),
                    }
                continue

            confidence = _compute_confidence(
                n_intervals=n_intervals,
                avail_pct=avail_pct,
                d1_bytes_per_hour=d1_bytes_per_hour,
                d2_bytes_per_hour=d2_bytes_per_hour,
                d1_rrc_mean=d1_rrc_mean,
                d2_rrc_mean=d2_rrc_mean,
                active_siblings=active_siblings,
            )

            reason = (
                f"Cell {cell_id} (site {site_id}) stayed available ({avail_pct:.1f}%) on Day 2 "
                f"from {_fmt_utc(run_start)} to {_fmt_utc(run_end)} ({n_intervals} consecutive intervals, "
                f"{hours:.1f}h) with {d2_bytes / 1e6:.2f} MB DL traffic and {d2_rrc_mean:.2f} mean RRC, "
                f"whereas Day 1 carried {d1_bytes / 1e9:.2f} GB ({d1_rrc_mean:.1f} mean RRC) in the same "
                f"slots and {active_siblings} sibling cell(s) remained active."
            )

            best_confirmed = {
                "cell_id": cell_id,
                "site_id": site_id,
                "availability_pct": round(avail_pct, 2),
                "day1_traffic_bytes": d1_bytes,
                "day2_traffic_bytes": d2_bytes,
                "day1_traffic_gb": round(d1_bytes / config.bytes_per_gb, 4),
                "day2_traffic_gb": round(d2_bytes / config.bytes_per_gb, 4),
                "start": _fmt_utc(run_start),
                "end": _fmt_utc(run_end),
                "time_range": time_range,
                "confidence": confidence,
                "reason": reason,
                "reasons": [reason],
                "evidence": {
                    "intervals": n_intervals,
                    "duration_hours": round(hours, 2),
                    "availability_pct": round(avail_pct, 2),
                    "day1_traffic_bytes": d1_bytes,
                    "day2_traffic_bytes": d2_bytes,
                    "day1_rrc_mean": round(d1_rrc_mean, 2),
                    "day2_rrc_mean": round(d2_rrc_mean, 2),
                    "prb_util_mean": round(prb_mean, 4) if prb_mean is not None else None,
                    "drop_calls": drop_calls,
                    "active_siblings": active_siblings,
                    "siblings": sibling_evidence,
                },
            }
            break

        if best_confirmed is not None:
            confirmed.append(best_confirmed)
        elif best_near_miss is not None:
            near_misses.append(best_near_miss)

    return SleepingAnalysis(sleeping_cells=confirmed, near_misses=near_misses)


def detect_sleeping_cells(
    series_by_cell: dict[str, list[Reading]],
    traffic_by_cell: dict[str, list[int]],
    cells: dict[str, Cell],
    windows_by_site: dict[str, list[Window]],
    incidents: list[Incident],
    config: Config,
    near_misses_out: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Return confirmed sleeping-cell findings; optionally populate near_misses_out."""
    analysis = analyze_sleeping_cells(
        series_by_cell=series_by_cell,
        traffic_by_cell=traffic_by_cell,
        cells=cells,
        windows_by_site=windows_by_site,
        incidents=incidents,
        config=config,
    )
    if near_misses_out is not None:
        near_misses_out.extend(analysis.near_misses)
    return analysis.sleeping_cells


def run_sleeping_detection(
    kpi_path: str | Path = "data/raw/kpi_5min.csv",
    cells_path: str | Path = "data/raw/cells.csv",
    maintenance_path: str | Path = "data/raw/maintenance.csv",
    output_path: str | Path = "data/output/sleeping_cells.json",
    config_path: str | Path = "config.yaml",
) -> SleepingAnalysis:
    """Run sleeping-cell detection on raw CSV files and write sleeping_cells.json."""
    config = load_config(config_path) if Path(config_path).is_file() else Config()
    cells = load_cells(cells_path)
    windows_by_site = load_windows(maintenance_path)
    vendor_by_cell = {cid: cell.vendor for cid, cell in cells.items()}
    sig = inspect.signature(iter_readings)
    readings_iter = (
        iter_readings(kpi_path, vendor_by_cell)
        if ("vendor_by_cell" in sig.parameters or len(sig.parameters) >= 2)
        else iter_readings(kpi_path)
    )
    clean_map = resolve_duplicates(readings_iter)
    series_by_cell = build_series(clean_map.values())

    traffic_by_cell: dict[str, list[int]] = {}
    all_runs = []
    find_sig = inspect.signature(find_cell_runs)
    accepts_site_id = "site_id" in find_sig.parameters
    for cell_id, series in sorted(series_by_cell.items()):
        traffic_by_cell[cell_id] = compute_traffic(series)
        site_id = cells[cell_id].site_id if cell_id in cells else ""
        if accepts_site_id:
            all_runs.extend(
                find_cell_runs(series, config.interval_minutes, config.min_consecutive_down, site_id=site_id)
            )
        else:
            all_runs.extend(
                find_cell_runs(series, config.interval_minutes, config.min_consecutive_down)
            )

    incidents = consolidate(all_runs)
    analysis = analyze_sleeping_cells(
        series_by_cell=series_by_cell,
        traffic_by_cell=traffic_by_cell,
        cells=cells,
        windows_by_site=windows_by_site,
        incidents=incidents,
        config=config,
    )

    out_file = Path(output_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    with open(out_file, "w", encoding="utf-8") as handle:
        json.dump(analysis.sleeping_cells, handle, indent=2)

    return analysis


if __name__ == "__main__":
    result = run_sleeping_detection()
    print(f"Confirmed sleeping cells ({len(result.sleeping_cells)}):")
    print(json.dumps(result.sleeping_cells, indent=2))
    print(f"\nNear misses ({len(result.near_misses)}):")
    print(json.dumps(result.near_misses, indent=2))
