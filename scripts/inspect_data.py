"""Inspect the raw NOC data and compare it with the data dictionary.

Usage:
    python scripts/inspect_data.py [--data-dir data/raw] [--dictionary FILE]

The script only reads files. It prints:

  * row counts, columns and null counts for each CSV
  * min/max of every numeric column
  * duplicate (cell_id, ts) pairs, and how many of them differ in dl_bytes_total
  * rows that arrive behind the running max timestamp, with the max lag
  * whether ingest_seq increases down the file
  * distinct avail_sec values below 300
  * cells with fewer than 576 readings
  * last reading timestamp per decommissioned cell versus decommissioned_at
  * prb_util range per vendor, to compare with the stated units

Then it prints every statement from the data dictionary next to the observed
values. It does not say which statement is wrong: it only shows both sides.
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.ingest import normalise_prb_util  # noqa: E402

EXPECTED_INTERVALS = 576
DOWN_AVAIL_SEC = 300
CELL_ID_PATTERN = re.compile(r"^.+-\d+$")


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


def as_int(text: str) -> int | None:
    value = (text or "").strip()
    if not value:
        return None
    try:
        return int(value)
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


def scan_kpi(path: Path, vendors: dict[str, str] | None = None) -> dict:
    """One streaming pass over kpi_5min.csv."""
    vendors = vendors or {}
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

    seq_first: int | None = None
    seq_last: int | None = None
    seq_previous: int | None = None
    seq_backwards = 0
    seq_repeats = 0

    cell_id_bad: list[str] = []
    cell_id_bad_count = 0

    vendor_prb: dict[str, dict] = {}

    with open(path, "r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        header = list(reader.fieldnames or [])
        for row in reader:
            rows += 1
            ts = parse_ts(row["ts"])
            cell_id = row["cell_id"]
            distinct_ts.add(ts)

            seq = as_int(row["ingest_seq"])
            if seq is not None:
                if seq_first is None:
                    seq_first = seq
                seq_last = seq
                if seq_previous is not None:
                    if seq < seq_previous:
                        seq_backwards += 1
                    elif seq == seq_previous:
                        seq_repeats += 1
                seq_previous = seq

            if not CELL_ID_PATTERN.match(cell_id):
                cell_id_bad_count += 1
                if len(cell_id_bad) < 10:
                    cell_id_bad.append(cell_id)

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

            prb = as_number(row["prb_util"])
            vendor = vendors.get(cell_id, "(not in cells.csv)")
            entry = vendor_prb.setdefault(
                vendor,
                {"n": 0, "min": None, "max": None, "at_most_1": 0, "norm_min": None, "norm_max": None},
            )
            if prb is not None:
                entry["n"] += 1
                entry["min"] = prb if entry["min"] is None else min(entry["min"], prb)
                entry["max"] = prb if entry["max"] is None else max(entry["max"], prb)
                if prb <= 1.0:
                    entry["at_most_1"] += 1
                # Same rule as ingest.iter_readings: CHARLIE sends a 0-1 ratio.
                norm = normalise_prb_util(prb, vendor)
                entry["norm_min"] = norm if entry["norm_min"] is None else min(entry["norm_min"], norm)
                entry["norm_max"] = norm if entry["norm_max"] is None else max(entry["norm_max"], norm)

            dl = as_int(row["dl_bytes_total"])
            key = (cell_id, ts)
            duplicate = duplicate_counter.get(key)
            if duplicate is None:
                duplicate_counter[key] = {"count": 1, "first_dl": dl, "differs": False}
            else:
                duplicate["count"] += 1
                if dl != duplicate["first_dl"]:
                    duplicate["differs"] = True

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
        "seq_first": seq_first,
        "seq_last": seq_last,
        "seq_backwards": seq_backwards,
        "seq_repeats": seq_repeats,
        "cell_id_bad_count": cell_id_bad_count,
        "cell_id_bad": cell_id_bad,
        "vendor_prb": vendor_prb,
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
    cell_vendors = stats["cell_vendors"]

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
    print(f"duplicate pairs that differ in dl_bytes_total: {kpi['duplicate_pairs_dl_differs']}")
    print(f"rows arriving behind the running max ts: {kpi['late_rows']}")
    print(f"max lag behind the running max: {kpi['max_lag_minutes']:.0f} minutes")
    print(f"distinct avail_sec values below {DOWN_AVAIL_SEC}: {kpi['avail_below'] or 'none'}")

    print_header("ARRIVAL ORDER (ingest_seq)")
    print(f"first ingest_seq in file: {kpi['seq_first']}")
    print(f"last ingest_seq in file: {kpi['seq_last']}")
    print(f"steps where ingest_seq goes down: {kpi['seq_backwards']}")
    print(f"steps where ingest_seq repeats: {kpi['seq_repeats']}")

    print_header("PRB_UTIL RANGE PER VENDOR")
    print(
        f"{'vendor':<12}{'cells':<8}{'readings':<10}{'raw min':<10}{'raw max':<10}"
        f"{'share<=1':<10}{'norm min':<10}{'norm max':<10}"
    )
    for vendor in sorted({cell["vendor"] for cell in cells}):
        count = sum(1 for cell in cells if cell["vendor"] == vendor)
        entry = kpi["vendor_prb"].get(
            vendor,
            {"n": 0, "min": None, "max": None, "at_most_1": 0, "norm_min": None, "norm_max": None},
        )
        share = (entry["at_most_1"] / entry["n"] * 100) if entry["n"] else 0.0
        share_text = f"{share:.1f}%"
        print(
            f"{vendor:<12}{count:<8}{entry['n']:<10}{fmt(entry['min']):<10}"
            f"{fmt(entry['max']):<10}{share_text:<10}{fmt(entry['norm_min']):<10}{fmt(entry['norm_max']):<10}"
        )
    print("norm = prb_util after the ingest rule: CHARLIE ratio x100, others unchanged")

    print_header("CELL ID FORMAT (site id + dash + sector number)")
    print(f"cell_ids that do not match '<site>-<digits>': {kpi['cell_id_bad_count']}")
    if kpi["cell_id_bad"]:
        print(f"  examples: {', '.join(kpi['cell_id_bad'])}")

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
            f"{naive_start.isoformat()}Z instead of {min(starts).isoformat()} (a 5 h 30 min shift)"
        )


# --------------------------------------------------------------------------- #
# data dictionary comparison
# --------------------------------------------------------------------------- #


def observation_lines(kpi: dict, cells: list[dict], windows: list[dict], columns: list[ColumnStats]) -> dict:
    def column(name: str) -> ColumnStats:
        return next(item for item in columns if item.name == name)

    short = sum(1 for n in kpi["per_cell_readings"].values() if n < EXPECTED_INTERVALS)
    decommissioned = [row for row in cells if (row.get("decommissioned_at") or "").strip()]
    vendors = ", ".join(
        f"{vendor} raw max={fmt(kpi['vendor_prb'].get(vendor, {}).get('max'))}"
        f" norm max={fmt(kpi['vendor_prb'].get(vendor, {}).get('norm_max'))}"
        for vendor in sorted({cell["vendor"] for cell in cells})
    )
    return {
        "rows_line": f"kpi rows={kpi['rows']}, cells rows={len(cells)}, maintenance rows={len(windows)}",
        "grid_line": (
            f"distinct ts={kpi['distinct_ts']}, readings per cell min/max="
            f"{min(kpi['per_cell_readings'].values())}/{max(kpi['per_cell_readings'].values())}, "
            f"cells under {EXPECTED_INTERVALS}={short}"
        ),
        "ts_line": f"ts range={kpi['ts_min'].isoformat()} .. {kpi['ts_max'].isoformat()}",
        "cells_line": f"distinct cells in kpi={kpi['cells']}, cells in cells.csv={len(cells)}",
        "cellid_line": (
            f"cell_ids not matching '<site>-<digits>'={kpi['cell_id_bad_count']}"
            + (f", examples={kpi['cell_id_bad'][:3]}" if kpi["cell_id_bad"] else "")
        ),
        "seq_line": (
            f"first seq={kpi['seq_first']}, last seq={kpi['seq_last']}, "
            f"downward steps={kpi['seq_backwards']}, repeated steps={kpi['seq_repeats']}, "
            f"rows behind running max ts={kpi['late_rows']}, max lag={kpi['max_lag_minutes']:.0f} min"
        ),
        "dup_line": (
            f"duplicate (cell_id, ts) pairs={kpi['duplicate_pairs']}, "
            f"differ in dl_bytes_total={kpi['duplicate_pairs_dl_differs']}, "
            f"extra rows={kpi['duplicate_rows_extra']}"
        ),
        "prb_line": (
            f"prb_util nulls={column('prb_util').nulls}, "
            f"min/max={fmt(column('prb_util').number_min)}/{fmt(column('prb_util').number_max)}"
        ),
        "vendor_line": f"prb_util per vendor: {vendors}",
        "avail_line": f"distinct avail_sec below {DOWN_AVAIL_SEC}={kpi['avail_below'] or 'none'}",
        "rrc_line": f"rrc_conn min/max={fmt(column('rrc_conn').number_min)}/{fmt(column('rrc_conn').number_max)}",
        "calls_line": (
            f"drop_calls min/max={fmt(column('drop_calls').number_min)}/{fmt(column('drop_calls').number_max)}, "
            f"call_attempts min/max={fmt(column('call_attempts').number_min)}/{fmt(column('call_attempts').number_max)}"
        ),
        "dl_line": (
            "dl_bytes_total min/max="
            f"{fmt(column('dl_bytes_total').number_min)}/{fmt(column('dl_bytes_total').number_max)}"
        ),
        "window_line": (
            f"windows={len(windows)}, sites={len({row['site_id'] for row in windows})}, "
            f"start (IST as written) {min(row['start_ist'] for row in windows)} .. "
            f"{max(row['start_ist'] for row in windows)}, "
            f"start in UTC {min(row['_start_utc'] for row in windows).isoformat()} .. "
            f"{max(row['_start_utc'] for row in windows).isoformat()}"
        ),
        "decommission_line": (
            f"cells with decommissioned_at={len(decommissioned)}, "
            "cells with a reading after decommissioned_at="
            f"{sum(1 for row in decommissioned if (kpi['per_cell_last_ts'].get(row['cell_id']) or datetime.min.replace(tzinfo=parse_ts(row['decommissioned_at']).tzinfo)) > parse_ts(row['decommissioned_at']))}"
        ),
        "handover_line": "not a data value: middleware must add this field to every JSON document",
    }


TOPICS: list[tuple[tuple[str, ...], str, str]] = [
    (
        ("ingest_seq", "arrival order", "increases down"),
        "arrival order",
        "seq_line",
    ),
    (
        ("start of the 5-minute", "5-minute interval", " ts ", "ts|"),
        "timestamp range",
        "ts_line",
    ),
    (
        ("site id", "sector", "dash"),
        "cell_id format",
        "cellid_line",
    ),
    (
        ("running downlink", "running", "counter", "dl_bytes_total"),
        "dl_bytes_total",
        "dl_line",
    ),
    (
        ("prb_util", "prb"),
        "prb_util",
        "prb_line",
    ),
    (
        ("alpha", "bravo", "charlie", "percentage", "ratio"),
        "prb_util units per vendor",
        "vendor_line",
    ),
    (
        ("rrc_conn", "connected users"),
        "rrc_conn",
        "rrc_line",
    ),
    (
        ("drop_calls", "call_attempts", "dropped", "attempted"),
        "call counters",
        "calls_line",
    ),
    (
        ("avail_sec", "seconds available", "available"),
        "avail_sec",
        "avail_line",
    ),
    (
        ("all cells", "exist"),
        "cell count",
        "cells_line",
    ),
    (
        ("decommission", "stops sending"),
        "decommissioned cells",
        "decommission_line",
    ),
    (
        ("maintenance", "ticket", "approved", "start_ist", "india time", "window"),
        "maintenance windows",
        "window_line",
    ),
    (
        ("576", "grid", "intervals"),
        "interval grid",
        "grid_line",
    ),
    (
        ("duplicate", "dedupe", "unique"),
        "duplicate (cell_id, ts) pairs",
        "dup_line",
    ),
    (
        ("row", "file", "record"),
        "row count",
        "rows_line",
    ),
    (
        ("handover_ref",),
        "handover_ref",
        "handover_line",
    ),
]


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
        if text.startswith("#") and "correction" in text.lower():
            # Notes about fixed text are not statements about the data.
            break
        if not text or text.startswith("#"):
            continue
        if set(text) <= set("-| "):
            continue
        if text.startswith(("-", "*")):
            text = text[1:].strip()
        statements.append(text)
    return statements


def load_dictionary(data_dir: Path, dictionary: Path | None) -> tuple[Path | None, list[str], str]:
    """Return the data-dictionary file, its statements and a note for the user."""
    if dictionary is not None:
        if not dictionary.is_file():
            return None, [], f"dictionary file not found: {dictionary}"
        return dictionary, _statements(dictionary), ""

    candidates = sorted(
        path for path in data_dir.iterdir() if path.is_file() and path.suffix.lower() != ".csv"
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


def print_comparison(
    dictionary_path: Path | None, statements: list[str], lines: dict, note: str
) -> None:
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
        for keywords, label, key in TOPICS:
            if any(keyword in text for keyword in keywords):
                facts.append(f"{label}: {lines[key]}")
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
            key = next(key for _, name, key in TOPICS if name == label)
            print(f"  {label}: {lines[key]}")


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect the raw NOC data.")
    parser.add_argument("--data-dir", default="data/raw", help="folder with the raw files")
    parser.add_argument(
        "--dictionary",
        default=None,
        help="data dictionary file; default: first non-CSV file in --data-dir",
    )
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

    cells = read_cells(cells_path)
    cell_vendors = {row["cell_id"]: row.get("vendor", "") for row in cells}
    kpi = scan_kpi(kpi_path, cell_vendors)
    windows = read_windows(windows_path)

    report(
        {
            "files": files,
            "kpi": kpi,
            "cells": cells,
            "windows": windows,
            "cell_vendors": cell_vendors,
        }
    )
    lines = observation_lines(kpi, cells, windows, files["kpi_5min.csv"]["stats"])
    dictionary_path, statements, note = load_dictionary(
        data_dir, Path(args.dictionary) if args.dictionary else None
    )
    print_comparison(dictionary_path, statements, lines, note)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
