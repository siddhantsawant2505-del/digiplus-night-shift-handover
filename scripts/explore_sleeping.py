"""Explore Day 1 vs Day 2 per-cell KPIs to identify sleeping-cell patterns."""

from __future__ import annotations

import inspect
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from noc.dedupe import resolve_duplicates  # noqa: E402
from noc.incidents import consolidate, find_cell_runs  # noqa: E402
from noc.ingest import iter_readings, load_cells, load_windows  # noqa: E402
from noc.ordering import build_series  # noqa: E402
from noc.traffic import compute_traffic  # noqa: E402

DAY1_START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
DAY2_START = datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)
DAY2_END = datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc)


def _fmt(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def _find_low_runs_day2(
    series: list[Any],
    traffic: list[int],
    max_bytes_per_interval: int = 1_000_000,
    max_rrc: int = 1,
    min_intervals: int = 6,
) -> list[tuple[int, int]]:
    """Return index ranges [start_idx, end_idx] (inclusive) of Day 2 low-traffic runs with avail_sec > 0."""
    runs: list[tuple[int, int]] = []
    start_idx: int | None = None
    prev_ts: datetime | None = None
    step = timedelta(minutes=5)

    for idx, (reading, dl_bytes) in enumerate(zip(series, traffic)):
        if not (DAY2_START <= reading.ts < DAY2_END):
            if start_idx is not None and idx - 1 - start_idx + 1 >= min_intervals:
                runs.append((start_idx, idx - 1))
            start_idx = None
            prev_ts = None
            continue

        is_low = reading.avail_sec > 0 and dl_bytes <= max_bytes_per_interval and reading.rrc_conn <= max_rrc
        if is_low:
            if start_idx is None:
                start_idx = idx
            elif prev_ts is not None and reading.ts - prev_ts != step:
                if idx - 1 - start_idx + 1 >= min_intervals:
                    runs.append((start_idx, idx - 1))
                start_idx = idx
            prev_ts = reading.ts
        else:
            if start_idx is not None and idx - 1 - start_idx + 1 >= min_intervals:
                runs.append((start_idx, idx - 1))
            start_idx = None
            prev_ts = None

    if start_idx is not None and len(series) - start_idx >= min_intervals:
        runs.append((start_idx, len(series) - 1))
    return runs


def main() -> int:
    kpi_path = REPO_ROOT / "data" / "raw" / "kpi_5min.csv"
    cells_path = REPO_ROOT / "data" / "raw" / "cells.csv"
    maint_path = REPO_ROOT / "data" / "raw" / "maintenance.csv"

    cells = load_cells(cells_path)
    windows_by_site = load_windows(maint_path)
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
    by_cell_ts: dict[str, dict[datetime, tuple[Any, int]]] = {}
    site_cells: dict[str, list[str]] = defaultdict(list)
    all_runs = []

    for cell_id, cell in sorted(cells.items()):
        site_cells[cell.site_id].append(cell_id)

    for cell_id, series in sorted(series_by_cell.items()):
        tr = compute_traffic(series)
        traffic_by_cell[cell_id] = tr
        by_cell_ts[cell_id] = {r.ts: (r, b) for r, b in zip(series, tr)}
        site_id = cells[cell_id].site_id if cell_id in cells else ""
        all_runs.extend(find_cell_runs(series, 5, 2, site_id=site_id))

    incidents = consolidate(all_runs)

    print("=== DECOMMISSIONED CELLS ===")
    for cid, cell in sorted(cells.items()):
        if cell.status.lower() != "active" or cell.decommissioned_at is not None:
            ser = series_by_cell.get(cid, [])
            last_ts = _fmt(ser[-1].ts) if ser else "NONE"
            print(
                f"  {cid} (site={cell.site_id}): status={cell.status}, "
                f"decomm_at={cell.decommissioned_at}, readings={len(ser)}, last_ts={last_ts}"
            )

    print("\n=== MAINTENANCE WINDOWS (UTC) ===")
    for site_id in sorted(windows_by_site):
        for w in windows_by_site[site_id]:
            print(f"  {w.ticket} site={site_id}: {_fmt(w.start)} .. {_fmt(w.end)} ({w.activity})")

    print("\n=== DAY 1 vs DAY 2 HOURLY RATIO OUTLIERS (Day2/Day1 < 0.35, Day1 >= 50 MB) ===")
    hourly_outliers: list[tuple[float, str, int, int, int]] = []
    for cid, series in sorted(series_by_cell.items()):
        tr = traffic_by_cell[cid]
        d1_by_hr: dict[int, int] = defaultdict(int)
        d2_by_hr: dict[int, int] = defaultdict(int)
        for r, b in zip(series, tr):
            if DAY1_START <= r.ts < DAY2_START:
                d1_by_hr[r.ts.hour] += b
            elif DAY2_START <= r.ts < DAY2_END:
                d2_by_hr[r.ts.hour] += b
        d1_tot = sum(d1_by_hr.values())
        d2_tot = sum(d2_by_hr.values())
        if d1_tot > 0 and d2_tot / d1_tot < 0.7:
            hourly_outliers.append((d2_tot / d1_tot, cid, d1_tot, d2_tot, len(series)))

    for ratio, cid, d1_tot, d2_tot, n_obs in sorted(hourly_outliers):
        cell = cells[cid]
        print(
            f"  {cid} (site={cell.site_id}, status={cell.status}): "
            f"ratio={ratio:.3f} Day1={d1_tot/1e9:.2f}GB Day2={d2_tot/1e9:.2f}GB n={n_obs}"
        )

    print("\n=== DAY 2 DAYTIME (02:00..18:00Z) LOW-TRAFFIC CELLS (>= 6 intervals, <= 1 MB) ===")
    for cid, series in sorted(series_by_cell.items()):
        tr = traffic_by_cell[cid]
        d2_day_low = [
            (r, b)
            for r, b in zip(series, tr)
            if DAY2_START <= r.ts < DAY2_END
            and 2 <= r.ts.hour < 18
            and r.avail_sec > 0
            and b <= 1_000_000
        ]
        if len(d2_day_low) >= 6:
            d1_same = [by_cell_ts[cid].get(r.ts - timedelta(days=1)) for r, _ in d2_day_low]
            d1_ok = [p for p in d1_same if p is not None]
            d1_b = sum(b for _, b in d1_ok)
            d1_rrc = sum(r.rrc_conn for r, _ in d1_ok) / len(d1_ok) if d1_ok else 0.0
            d2_b = sum(b for _, b in d2_day_low)
            d2_rrc = sum(r.rrc_conn for r, _ in d2_day_low) / len(d2_day_low)
            d2_prb_vals = [r.prb_util for r, _ in d2_day_low if r.prb_util is not None]
            d2_prb = sum(d2_prb_vals) / len(d2_prb_vals) if d2_prb_vals else -1.0
            print(
                f"  {cid} ({cells[cid].status}): n={len(d2_day_low)} "
                f"{_fmt(d2_day_low[0][0].ts)}..{_fmt(d2_day_low[-1][0].ts + timedelta(minutes=5))} "
                f"D1_same={d1_b/1e6:.1f}MB(rrc={d1_rrc:.1f}) "
                f"D2={d2_b/1e6:.2f}MB(rrc={d2_rrc:.2f}, prb={d2_prb:.2f})"
            )

    candidates = []
    for cid, series in sorted(series_by_cell.items()):
        tr = traffic_by_cell[cid]
        runs = _find_low_runs_day2(series, tr, max_bytes_per_interval=1_000_000, max_rrc=2, min_intervals=6)
        for s_idx, e_idx in runs:
            run_slice = series[s_idx : e_idx + 1]
            run_tr = tr[s_idx : e_idx + 1]
            run_start = run_slice[0].ts
            run_end = run_slice[-1].ts + timedelta(minutes=5)
            n_int = len(run_slice)
            cell = cells[cid]

            d1_slots = [by_cell_ts[cid].get(r.ts - timedelta(days=1)) for r in run_slice]
            d1_present = [pair for pair in d1_slots if pair is not None]
            d1_bytes = sum(b for _, b in d1_present)
            d1_rrc_mean = (
                sum(r.rrc_conn for r, _ in d1_present) / len(d1_present) if d1_present else 0.0
            )
            d2_bytes = sum(run_tr)
            d2_rrc_mean = sum(r.rrc_conn for r in run_slice) / n_int
            avail_pct = (sum(r.avail_sec for r in run_slice) / (n_int * 300)) * 100.0

            in_maint = any(
                not (run_end <= w.start or run_start >= w.end)
                for w in windows_by_site.get(cell.site_id, [])
            )
            in_down = any(
                cid in inc.cell_ids and not (run_end <= inc.start or run_start >= inc.end)
                for inc in incidents
            )

            sib_summaries = []
            for sib_id in sorted(site_cells[cell.site_id]):
                if sib_id == cid:
                    continue
                sib_vals = [by_cell_ts.get(sib_id, {}).get(r.ts) for r in run_slice]
                sib_ok = [p for p in sib_vals if p is not None]
                sib_bytes = sum(b for _, b in sib_ok)
                sib_rrc = sum(r.rrc_conn for r, _ in sib_ok) / len(sib_ok) if sib_ok else 0.0
                sib_summaries.append((sib_id, sib_bytes, sib_rrc, len(sib_ok)))

            candidates.append(
                (
                    n_int,
                    cid,
                    cell.site_id,
                    cell.status,
                    run_start,
                    run_end,
                    avail_pct,
                    d1_bytes,
                    d2_bytes,
                    d1_rrc_mean,
                    d2_rrc_mean,
                    in_maint,
                    in_down,
                    sib_summaries,
                )
            )

    print("\n=== DAY 2 RUNS WHERE DAY 1 SAME-SLOT WAS BUSY (D1 >= 20 MB, >= 6 intervals) ===")
    for item in sorted(candidates, key=lambda x: (-x[0], x[1], x[4])):
        (
            n_int,
            cid,
            site_id,
            status,
            r_start,
            r_end,
            avail_pct,
            d1_b,
            d2_b,
            d1_rrc,
            d2_rrc,
            in_maint,
            in_down,
            sibs,
        ) = item
        if d1_b < 20_000_000:
            continue
        sib_str = "; ".join(
            f"{sid}: {sb/1e6:.1f}MB rrc={sr:.1f} n={sn}" for sid, sb, sr, sn in sibs
        )
        print(
            f"  {cid} (site={site_id}, status={status}): n={n_int} ({n_int*5/60:.1f}h) "
            f"{_fmt(r_start)}..{_fmt(r_end)} avail={avail_pct:.1f}% "
            f"D1={d1_b/1e6:.2f}MB(rrc={d1_rrc:.1f}) D2={d2_b/1e6:.2f}MB(rrc={d2_rrc:.2f}) "
            f"maint={in_maint} down_inc={in_down} | sibs=[{sib_str}]"
        )

    print("\n=== ALL DAY 2 LOW/ZERO TRAFFIC & LOW RRC RUNS (summary top 30) ===")
    for item in sorted(candidates, key=lambda x: (-x[0], x[1], x[4]))[:30]:
        (
            n_int,
            cid,
            site_id,
            status,
            r_start,
            r_end,
            avail_pct,
            d1_b,
            d2_b,
            d1_rrc,
            d2_rrc,
            in_maint,
            in_down,
            sibs,
        ) = item
        sib_str = "; ".join(
            f"{sid}: {sb/1e6:.1f}MB rrc={sr:.1f} n={sn}" for sid, sb, sr, sn in sibs
        )
        print(
            f"  {cid} (site={site_id}, status={status}): n={n_int} ({n_int*5/60:.1f}h) "
            f"{_fmt(r_start)}..{_fmt(r_end)} avail={avail_pct:.1f}% "
            f"D1={d1_b/1e6:.2f}MB(rrc={d1_rrc:.1f}) D2={d2_b/1e6:.2f}MB(rrc={d2_rrc:.2f}) "
            f"maint={in_maint} down_inc={in_down} | sibs=[{sib_str}]"
        )

    print("\n=== INSPECT MH9451-3 & MH8979-3 GAP BOUNDARIES ===")
    for cid, t0, t1 in [
        ("MH9451-3", datetime(2026, 12, 8, 5, 25, tzinfo=timezone.utc), datetime(2026, 12, 8, 5, 50, tzinfo=timezone.utc)),
        ("MH8979-3", datetime(2026, 12, 8, 6, 50, tzinfo=timezone.utc), datetime(2026, 12, 8, 7, 35, tzinfo=timezone.utc)),
    ]:
        print(f"  {cid}:")
        for r in series_by_cell[cid]:
            if t0 <= r.ts <= t1:
                b = by_cell_ts[cid][r.ts][1]
                print(
                    f"    {_fmt(r.ts)} avail={r.avail_sec} dl={b} rrc={r.rrc_conn} "
                    f"prb={r.prb_util} drop={r.drop_calls}"
                )

    print("\n=== WIDE SCAN: Day 2 >= 12 consec intervals (avail>0, dl<=10MB/int) & D1>=500MB ===")
    step = timedelta(minutes=5)
    for cid, series in sorted(series_by_cell.items()):
        tr = traffic_by_cell[cid]
        run: list[tuple[Any, int]] = []

        def check_wide(rlist: list[tuple[Any, int]]) -> None:
            if len(rlist) < 12:
                return
            d1 = [by_cell_ts[cid].get(r.ts - timedelta(days=1)) for r, _ in rlist]
            d1_ok = [x for x in d1 if x is not None]
            d1_b = sum(b for _, b in d1_ok)
            if d1_b >= 500_000_000:
                d2_b = sum(b for _, b in rlist)
                rrc = sum(r.rrc_conn for r, _ in rlist) / len(rlist)
                prb_vals = [r.prb_util for r, _ in rlist if r.prb_util is not None]
                prb = sum(prb_vals) / len(prb_vals) if prb_vals else -1.0
                print(
                    f"  {cid} ({cells[cid].status}): n={len(rlist)} "
                    f"{_fmt(rlist[0][0].ts)}..{_fmt(rlist[-1][0].ts + step)} "
                    f"D1={d1_b/1e6:.1f}MB D2={d2_b/1e6:.2f}MB rrc={rrc:.2f} prb={prb:.2f}"
                )

        for r, b in zip(series, tr):
            if DAY2_START <= r.ts < DAY2_END and r.avail_sec > 0 and b <= 10_000_000:
                if run and r.ts - run[-1][0].ts != step:
                    check_wide(run)
                    run = []
                run.append((r, b))
            else:
                check_wide(run)
                run = []
        check_wide(run)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
