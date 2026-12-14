"""Inspect the raw NOC data and compare it with the data dictionary.

Usage:
    python scripts/inspect_data.py [--data-dir data/raw]

The script only reads files. It prints:

  * row counts, columns and null counts for each CSV
  * min/max of every numeric column
  * duplicate (cell_id, ts) pairs, and how many of them differ in dl_bytes_total
  * rows that arrive behind the running max timestamp, with the max lag
  * distinct avail_sec values below 300
  * cells with fewer than 576 readings
  * last reading timestamp per decommissioned cell versus decommissioned_at

Then it prints every statement from the data dictionary next to the observed
values. It does not say which statement is wrong: it only shows both sides.
"""

from __future__ import annotations

import argparse
import csv
import sys
from datetime import datetime
from pathlib import Path

EXPECTED_INTERVALS = 576
DOWN_AVAIL_SEC = 300


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #


def parse_ts(text: str) -> datetime:
    value = text.strip()
    if value.endswith("Z") or value.endswith("z"):
        value = value[:-1] + "+00:00"
    return datetime.fromisoformat(value)


def as_number(text: str) -> float | None:
    value = (text or "").strip()
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def as_utc(moment: datetime | None) -> datetime | None:
    """Treat a naive maintenance time as IST and convert it to UTC."""
    if moment is None:
        return None
    from zoneinfo import ZoneInfo

    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=ZoneInfo("Asia/Kolkata"))
    return moment.astimezone(ZoneInfo("UTC"))


def as_int(text: str) -> int | None:
    value = (text or "").strip()
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        return None


def fmt(value: float | int | None) -> str:
    if value is None:
        return "none"
    if isinstance(value, float) and value == int(value):
        return f"{int(value)}"
    return f"{value:g}" if isinstance(value, float) else str(value)


class ColumnStats:
    """Null counts plus min/max for numbers, and min/max for times."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.nulls = 0
        self.number_min: float | None = None
        self.number_max: float | None = None
        self.number_count = 0
        self.time_min: datetime | None = None
        self.time_max: datetime | None = None
        self.time_count = 0

    def add(self, raw: str) -> None:
        if (raw or "").strip() == "":
            self.nulls += 1
            return
        number = as_number(raw)
        if number is not None:
            self.number_count += 1
            if self.number_min is None or number < self.number_min:
                self.number_min = number
            if self.number_max is None or number > self.number_max:
                self.number_max = number
            return
        try:
            moment = parse_ts(raw)
        except ValueError:
            return
        self.time_count += 1
        if self.time_min is None or moment < self.time_min:
            self.time_min = moment
        if self.time_max is None or moment > self.time_max:
            self.time_max = moment

    def describe(self) -> str:
        parts = [f"nulls={self.nulls}"]
        if self.number_count:
            parts.append(f"min={fmt(self.number_min)}")
            parts.append(f"max={fmt(self.number_max)}")
        if self.time_count:
            parts.append(f"time_min={self.time_min.isoformat()}")
            parts.append(f"time_max={self.time_max.isoformat()}")
        return f"{self.name}: " + ", ".join(parts)


# --------------------------------------------------------------------------- #
# per-file scan
# --------------------------------------------------------------------------- #


def scan_csv(path: Path) -> tuple[list[str], int, list[ColumnStats]]:
    """Return (columns, rows, stats per column)."""
    with open(path, "r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration:
            return [], 0, []
        stats = [ColumnStats(name) for name in header]
        rows = 0
        for row in reader:
            rows += 1
            for index, column in enumerate(stats):
                column.add(row[index] if index < len(row) else "")
    return header, rows, stats


def scan_kpi(path: Path) -> dict:
    """One streaming pass over kpi_5min.csv."""
    per_cell_readings: dict[str, int] = {}
    per_cell_last_ts: dict[str, datetime] = {}
    duplicate_counter: dict[tuple[str, datetime], dict] = {}
    avail_below: set[int] = set()
    ts_min: datetime | None = None
    ts_max: datetime | None = None
    distinct_ts: set[datetime] = set()
    running_max: datetime | None = None
    late_rows = 0
    max_lag_minutes = 0.0
    rows = 0
    header: list[str] = []

    with open(path, "r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        header = list(reader.fieldnames or [])
        for row in reader:
            rows += 1
            ts = parse_ts(row["ts"])
            cell_id = row["cell_id"]
            distinct_ts.add(ts)

            if ts_min is None or ts < ts_min:
                ts_min = ts
            if ts_max is None or ts > ts_max:
                ts_max = ts

            if running_max is not None and ts < running_max:
                late_rows += 1
                lag = (running_max - ts).total_seconds() / 60.0
                max_lag_minutes = max(max_lag_minutes, lag)
            if running_max is None or ts > running_max:
                running_max = ts

            per_cell_readings[cell_id] = per_cell_readings.get(cell_id, 0) + 1
            last = per_cell_last_ts.get(cell_id)
            if last is None or ts > last:
                per_cell_last_ts[cell_id] = ts

            avail = as_int(row["avail_sec"])
            if avail is not None and avail < DOWN_AVAIL_SEC:
                avail_below.add(avail)

            dl = as_int(row["dl_bytes_total"])
            key = (cell_id, ts)
            entry = duplicate_counter.get(key)
            if entry is None:
                duplicate_counter[key] = {"count": 1, "first_dl": dl, "differs": False}
            else:
                entry["count"] += 1
                if dl != entry["first_dl"]:
                    entry["differs"] = True

    duplicate_pairs = [entry for entry in duplicate_counter.values() if entry["count"] > 1]
    return {
        "columns": header,
        "rows": rows,
        "ts_min": ts_min,
        "ts_max": ts_max,
        "distinct_ts": len(distinct_ts),
        "cells": len(per_cell_readings),
        "per_cell_readings": per_cell_readings,
        "per_cell_last_ts": per_cell_last_ts,
        "duplicate_pairs": len(duplicate_pairs),
        "duplicate_rows_extra": sum(entry["count"] - 1 for entry in duplicate_pairs),
        "duplicate_pairs_dl_differs": sum(1 for entry in duplicate_pairs if entry["differs"]),
        "late_rows": late_rows,
        "max_lag_minutes": max_lag_minutes,
        "avail_below": sorted(avail_below),
    }


def read_cells(path: Path) -> list[dict]:
    with open(path, "r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def read_windows(path: Path) -> list[dict]:
    with open(path, "r", encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        row["_start"] = parse_ts(row["start_ist"]) if row.get("start_ist") else None
        row["_end"] = parse_ts(row["end_ist"]) if row.get("end_ist") else None
        row["_start_utc"] = as_utc(row["_start"])
        row["_end_utc"] = as_utc(row["_end"])
    return rows


# --------------------------------------------------------------------------- #
# report
# --------------------------------------------------------------------------- #


def print_header(title: str) -> None:
    print()
    print(title)
    print("=" * len(title))


def report(stats: dict) -> None:
    kpi = stats["kpi"]
    cells = stats["cells"]
    windows = stats["windows"]

    print_header("FILE SUMMARY")
    for name in ("kpi_5min.csv", "cells.csv", "maintenance.csv"):
        item = stats["files"][name]
        print(f"{name}: rows={item['rows']}, columns={len(item['columns'])}")
        print(f"  columns: {', '.join(item['columns'])}")
        for column in item["stats"]:
            print(f"  {column.describe()}")

    print_header("KPI COUNTS AND QUALITY")
    print(f"kpi rows: {kpi['rows']}")
    print(f"distinct ts: {kpi['distinct_ts']} (expected {EXPECTED_INTERVALS})")
    print(f"ts range: {kpi['ts_min'].isoformat()} .. {kpi['ts_max'].isoformat()}")
    print(f"distinct cells: {kpi['cells']}")
    print(
        f"cells with fewer than {EXPECTED_INTERVALS} readings: "
        f"{sum(1 for n in kpi['per_cell_readings'].values() if n < EXPECTED_INTERVALS)}"
    )
    short = sorted((n, cell) for cell, n in kpi["per_cell_readings"].items() if n < EXPECTED_INTERVALS)
    for count, cell in short[:10]:
        print(f"  {cell}: {count} readings")
    if len(short) > 10:
        print(f"  ... and {len(short) - 10} more")
    print(f"duplicate (cell_id, ts) pairs: {kpi['duplicate_pairs']}")
    print(f"extra rows from duplicates: {kpi['duplicate_rows_extra']}")
    print(
        "duplicate pairs that differ in dl_bytes_total: "
        f"{kpi['duplicate_pairs_dl_differs']}"
    )
    print(f"rows arriving behind the running max ts: {kpi['late_rows']}")
    print(f"max lag behind the running max: {kpi['max_lag_minutes']:.0f} minutes")
    print(f"distinct avail_sec values below {DOWN_AVAIL_SEC}: {kpi['avail_below'] or 'none'}")

    print_header("DECOMMISSIONED CELLS: LAST READING VS decommissioned_at")
    print(f"{'cell_id':<14}{'status':<18}{'last_reading_utc':<26}{'decommissioned_at':<26}{'readings_after'}")
    for row in cells:
        decommissioned = (row.get("decommissioned_at") or "").strip()
        status = (row.get("status") or "").strip()
        if not decommissioned and status.upper() != "DECOMMISSIONED":
            continue
        last = kpi["per_cell_last_ts"].get(row["cell_id"])
        marker = parse_ts(decommissioned) if decommissioned else None
        after = "n/a"
        if last is not None and marker is not None:
            after = str(int((last > marker)))
        print(
            f"{row['cell_id']:<14}{status:<18}"
            f"{(last.isoformat() if last else 'none'):<26}"
            f"{(marker.isoformat() if marker else 'none'):<26}{after}"
        )

    print_header("MAINTENANCE WINDOWS")
    print(f"windows: {len(windows)}")
    starts = [row["_start_utc"] for row in windows if row["_start_utc"] is not None]
    ends = [row["_end_utc"] for row in windows if row["_end_utc"] is not None]
    if starts:
        print(f"start_ist as written: {min(row['start_ist'] for row in windows)} .. {max(row['start_ist'] for row in windows)}")
        print(f"start_ist read as IST, shown in UTC: {min(starts).isoformat()} .. {max(starts).isoformat()}")
        print(f"end_ist read as IST, shown in UTC: {min(ends).isoformat()} .. {max(ends).isoformat()}")
        print(f"kpi ts range for comparison: {kpi['ts_min'].isoformat()} .. {kpi['ts_max'].isoformat()}")
        naive_start = min(row["_start"] for row in windows if row["_start"] is not None)
        print(
            "if that IST start were read as UTC by mistake, the window would start "
            f"{naive_start.isoformat()}Z instead of {min(starts).isoformat()} "
            "(a 5 h 30 min shift)"
        )


# --------------------------------------------------------------------------- #
# data dictionary comparison
# --------------------------------------------------------------------------- #

TOPICS: list[tuple[tuple[str, ...], str, callable]] = [
    (("ingest_seq", "duplicate", "dup"), "duplicate (cell_id, ts) pairs", lambda s: s["dup_line"]),
    (("late", "behind", "ingest order", "arriv"), "arrival order", lambda s: s["late_line"]),
    (("576", "interval", "5-minute", "5 minute", "grid"), "interval grid", lambda s: s["grid_line"]),
    (("480", "cell"), "cell count", lambda s: s["cells_line"]),
    (("prb_util", "prb"), "prb_util", lambda s: s["prb_line"]),
    (("avail_sec", "down", "availability"), "avail_sec", lambda s: s["avail_line"]),
    (("ist", "maintenance", "+5:30", "window", "convert"), "maintenance windows", lambda s: s["window_line"]),
    (("decommission", "status"), "decommissioned cells", lambda s: s["decommission_line"]),
    (("dl_bytes", "bytes", "counter"), "dl_bytes_total", lambda s: s["dl_line"]),
    (("utc", "iso", "timestamp", " ts"), "timestamp range", lambda s: s["ts_line"]),
    (("row", "record", "278"), "row count", lambda s: s["rows_line"]),
]


def comparison_lines(kpi: dict, cells: list[dict], windows: list[dict], kpi_stats: list[ColumnStats]) -> dict:
    short = sum(1 for n in kpi["per_cell_readings"].values() if n < EXPECTED_INTERVALS)
    decommissioned = [r for r in cells if (r.get("decommissioned_at") or "").strip()]

    def column(name: str) -> ColumnStats:
        return next(item for item in kpi_stats if item.name == name)
    return {
        "rows_line": f"kpi rows={kpi['rows']}, cells rows={len(cells)}, maintenance rows={len(windows)}",
        "grid_line": (
            f"distinct ts={kpi['distinct_ts']}, readings per cell min/max="
            f"{min(kpi['per_cell_readings'].values())}/{max(kpi['per_cell_readings'].values())}, "
            f"cells under {EXPECTED_INTERVALS}={short}"
        ),
        "cells_line": f"distinct cells in kpi={kpi['cells']}, cells in cells.csv={len(cells)}",
        "ts_line": f"ts range={kpi['ts_min'].isoformat()} .. {kpi['ts_max'].isoformat()}",
        "dup_line": (
            f"duplicate (cell_id, ts) pairs={kpi['duplicate_pairs']}, "
            f"differ in dl_bytes_total={kpi['duplicate_pairs_dl_differs']}, "
            f"extra rows={kpi['duplicate_rows_extra']}"
        ),
        "late_line": (
            f"rows behind running max ts={kpi['late_rows']}, "
            f"max lag={kpi['max_lag_minutes']:.0f} min"
        ),
        "prb_line": f"prb_util nulls={column('prb_util').nulls}, min/max={fmt(column('prb_util').number_min)}/{fmt(column('prb_util').number_max)}",
        "avail_line": f"distinct avail_sec below {DOWN_AVAIL_SEC}={kpi['avail_below'] or 'none'}",
        "window_line": (
            f"windows={len(windows)}, sites={len({w['site_id'] for w in windows})}"
        ),
        "decommission_line": f"cells with decommissioned_at={len(decommissioned)}",
        "dl_line": (
            "dl_bytes_total min/max="
            f"{fmt(column('dl_bytes_total').number_min)}/{fmt(column('dl_bytes_total').number_max)}"
        ),
    }


def _statements(path: Path, section: str | None = None) -> list[str]:
    """Return the statements of a document, or of one section only."""
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    if section is not None:
        start = end = None
        for index, line in enumerate(lines):
            stripped = line.strip()
            if start is None and stripped.startswith("#") and section.lower() in stripped.lower():
                start = index + 1
            elif start is not None and stripped.startswith("#"):
                end = index
                break
        if start is not None:
            lines = lines[start:end]

    statements: list[str] = []
    for line in lines:
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        if text.startswith(("-", "*")):
            text = text[1:].strip()
        statements.append(text)
    return statements


def load_dictionary(data_dir: Path) -> tuple[Path | None, list[str], str]:
    """Return the data-dictionary file, its statements and a note for the user."""
    candidates = sorted(
        path
        for path in data_dir.iterdir()
        if path.is_file() and path.suffix.lower() != ".csv"
    )
    if candidates:
        path = candidates[0]
        return path, _statements(path), ""

    fallback = Path(__file__).resolve().parents[1] / "docs" / "CONTRACT.md"
    note = (
        f"no data dictionary found in {data_dir} (only CSV files are there); "
        "the statements below come from docs/CONTRACT.md instead"
    )
    if fallback.is_file():
        return fallback, _statements(fallback, section="Facts about the data"), note
    return None, [], note


def print_comparison(dictionary_path: Path | None, statements: list[str], lines: dict, note: str) -> None:
    print_header("DATA DICTIONARY VS OBSERVED")
    if note:
        print(f"note: {note}")
    if dictionary_path is None:
        print("no data dictionary and no fallback document")
        return
    print(f"dictionary: {dictionary_path}")
    if not statements:
        print("dictionary has no statements to compare")
        return
    matched: set[str] = set()
    for index, statement in enumerate(statements, start=1):
        text = statement.lower()
        print(f"[{index}] {statement}")
        facts: list[str] = []
        for keywords, label, getter in TOPICS:
            if any(keyword in text for keyword in keywords):
                facts.append(f"{label}: {getter(lines)}")
                matched.add(label)
        if facts:
            for fact in facts:
                print(f"      observed -> {fact}")
        else:
            print("      observed -> (no matching metric)")
    missing = [label for _, label, _ in TOPICS if label not in matched]
    if missing:
        print()
        print("metrics not matched by any statement:")
        for label in missing:
            getter = next(g for _, name, g in TOPICS if name == label)
            print(f"  {label}: {getter(lines)}")


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect the raw NOC data.")
    parser.add_argument("--data-dir", default="data/raw", help="folder with the raw files")
    args = parser.parse_args(argv)
    data_dir = Path(args.data_dir)
    if not data_dir.is_dir():
        print(f"data folder not found: {data_dir}", file=sys.stderr)
        return 2

    kpi_path = data_dir / "kpi_5min.csv"
    cells_path = data_dir / "cells.csv"
    windows_path = data_dir / "maintenance.csv"
    for path in (kpi_path, cells_path, windows_path):
        if not path.is_file():
            print(f"missing file: {path}", file=sys.stderr)
            return 2

    files: dict[str, dict] = {}
    for name in ("kpi_5min.csv", "cells.csv", "maintenance.csv"):
        columns, rows, column_stats = scan_csv(data_dir / name)
        files[name] = {"columns": columns, "rows": rows, "stats": column_stats}

    kpi = scan_kpi(kpi_path)
    cells = read_cells(cells_path)
    windows = read_windows(windows_path)

    report({"files": files, "kpi": kpi, "cells": cells, "windows": windows})
    lines = comparison_lines(kpi, cells, windows, files["kpi_5min.csv"]["stats"])
    dictionary_path, statements, note = load_dictionary(data_dir)
    print_comparison(dictionary_path, statements, lines, note)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
