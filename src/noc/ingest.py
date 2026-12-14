"""Streaming readers for the raw NOC CSV files (see docs/CONTRACT.md).

Nothing is skipped silently: a malformed row raises ValueError with the file
name and line number.
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from .models import Cell, Reading, Window

IST = "Asia/Kolkata"

READING_COLUMNS = (
    "ingest_seq",
    "ts",
    "cell_id",
    "dl_bytes_total",
    "prb_util",
    "rrc_conn",
    "drop_calls",
    "call_attempts",
    "avail_sec",
)

CELL_COLUMNS = (
    "cell_id",
    "site_id",
    "cluster",
    "vendor",
    "band_mhz",
    "status",
    "decommissioned_at",
)

WINDOW_COLUMNS = ("ticket", "site_id", "activity", "start_ist", "end_ist")


def _error(path: Path, line: int, message: str) -> ValueError:
    return ValueError(f"{path}:{line}: {message}")


def parse_utc(value: str, path: Path, line: int, field: str) -> datetime:
    """Parse an ISO timestamp and return an aware UTC datetime."""
    text = value.strip()
    if not text:
        raise _error(path, line, f"empty {field}")
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise _error(path, line, f"bad {field} {value!r}") from None
    if parsed.tzinfo is None:
        raise _error(path, line, f"{field} {value!r} has no timezone")
    return parsed.astimezone(timezone.utc)


def _parse_int(value: str, path: Path, line: int, field: str) -> int:
    text = (value or "").strip()
    if not text:
        raise _error(path, line, f"empty {field}")
    try:
        return int(text)
    except ValueError:
        raise _error(path, line, f"bad {field} {value!r}") from None


def _parse_float_or_none(value: str, path: Path, line: int, field: str) -> float | None:
    """Empty means missing (None), never 0."""
    text = (value or "").strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        raise _error(path, line, f"bad {field} {value!r}") from None


def _checked_reader(path: Path, expected: tuple[str, ...]):
    """Open a CSV and yield (line, row) rows, checking the header first."""
    handle_path = Path(path)
    if not handle_path.is_file():
        raise FileNotFoundError(f"no such file: {handle_path}")

    with open(handle_path, "r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        header = tuple(name.strip() for name in (reader.fieldnames or ()))
        missing = [name for name in expected if name not in header]
        if missing:
            raise _error(handle_path, 1, f"missing columns {missing}; header is {list(header)}")
        reader.fieldnames = list(header)
        for row in reader:
            yield reader.line_num, row


RATIO_VENDORS = frozenset({"CHARLIE"})


def normalise_prb_util(value: float | None, vendor: str | None = None) -> float | None:
    """Return prb_util as a percentage, or None when the value is empty.

    CHARLIE sends a 0-1 ratio, so it is scaled by 100. ALPHA and BRAVO send a
    percentage and are returned as they are. This was found by inspecting the
    data; the data dictionary states the opposite for BRAVO and CHARLIE.
    """
    if value is None:
        return None
    if vendor is not None and str(vendor).strip().upper() in RATIO_VENDORS:
        return round(value * 100.0, 6)
    return value


def _vendor_of(vendor_by_cell, cell_id: str) -> str | None:
    """Accept cell_id -> vendor string, or cell_id -> Cell."""
    entry = vendor_by_cell.get(cell_id)
    if entry is None:
        return None
    vendor = getattr(entry, "vendor", entry)
    return vendor if vendor is None else str(vendor)


def iter_readings(path: str | Path, vendor_by_cell) -> Iterator[Reading]:
    """Stream kpi_5min.csv row by row and yield Reading objects.

    ``vendor_by_cell`` maps cell_id to the vendor (a string, or a Cell). It is
    needed to normalise prb_util, because vendors send different units. A row
    with a prb_util value and no known vendor raises ValueError.
    """
    source = Path(path)
    for line, row in _checked_reader(source, READING_COLUMNS):
        if None in row:
            raise _error(source, line, f"too many fields, extra values {row[None]}")
        cell_id = (row["cell_id"] or "").strip()
        if not cell_id:
            raise _error(source, line, "empty cell_id")
        prb_util = _parse_float_or_none(row["prb_util"], source, line, "prb_util")
        if prb_util is not None:
            vendor = _vendor_of(vendor_by_cell, cell_id)
            if vendor is None:
                raise _error(
                    source,
                    line,
                    f"no vendor for cell {cell_id!r}; cannot normalise prb_util",
                )
            prb_util = normalise_prb_util(prb_util, vendor)
        yield Reading(
            ingest_seq=_parse_int(row["ingest_seq"], source, line, "ingest_seq"),
            ts=parse_utc(row["ts"], source, line, "ts"),
            cell_id=cell_id,
            dl_bytes_total=_parse_int(row["dl_bytes_total"], source, line, "dl_bytes_total"),
            prb_util=prb_util,
            rrc_conn=_parse_int(row["rrc_conn"], source, line, "rrc_conn"),
            drop_calls=_parse_int(row["drop_calls"], source, line, "drop_calls"),
            call_attempts=_parse_int(row["call_attempts"], source, line, "call_attempts"),
            avail_sec=_parse_int(row["avail_sec"], source, line, "avail_sec"),
        )


def load_cells(path: str | Path) -> dict[str, Cell]:
    """Read cells.csv into a dict keyed by cell_id. Times are UTC."""
    source = Path(path)
    cells: dict[str, Cell] = {}
    for line, row in _checked_reader(source, CELL_COLUMNS):
        if None in row:
            raise _error(source, line, f"too many fields, extra values {row[None]}")
        cell_id = (row["cell_id"] or "").strip()
        if not cell_id:
            raise _error(source, line, "empty cell_id")
        if cell_id in cells:
            raise _error(source, line, f"duplicate cell_id {cell_id!r}")
        decommissioned_raw = (row["decommissioned_at"] or "").strip()
        cells[cell_id] = Cell(
            cell_id=cell_id,
            site_id=(row["site_id"] or "").strip(),
            cluster=(row["cluster"] or "").strip(),
            vendor=(row["vendor"] or "").strip(),
            band_mhz=_parse_int(row["band_mhz"], source, line, "band_mhz"),
            status=(row["status"] or "").strip(),
            decommissioned_at=(
                parse_utc(decommissioned_raw, source, line, "decommissioned_at")
                if decommissioned_raw
                else None
            ),
        )
    return cells


def _parse_ist(value: str, path: Path, line: int, field: str) -> datetime:
    """Parse an IST wall-clock timestamp and convert it to UTC."""
    from zoneinfo import ZoneInfo

    text = value.strip()
    if not text:
        raise _error(path, line, f"empty {field}")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise _error(path, line, f"bad {field} {value!r}") from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=ZoneInfo(IST))
    return parsed.astimezone(timezone.utc)


def load_windows(path: str | Path) -> dict[str, list[Window]]:
    """Read maintenance.csv into windows per site, in UTC, sorted by start."""
    source = Path(path)
    windows: dict[str, list[Window]] = {}
    for line, row in _checked_reader(source, WINDOW_COLUMNS):
        if None in row:
            raise _error(source, line, f"too many fields, extra values {row[None]}")
        site_id = (row["site_id"] or "").strip()
        if not site_id:
            raise _error(source, line, "empty site_id")
        start = _parse_ist(row["start_ist"], source, line, "start_ist")
        end = _parse_ist(row["end_ist"], source, line, "end_ist")
        if end < start:
            raise _error(source, line, f"end_ist is before start_ist ({row['end_ist']!r} < {row['start_ist']!r})")
        windows.setdefault(site_id, []).append(
            Window(
                ticket=(row["ticket"] or "").strip(),
                site_id=site_id,
                activity=(row["activity"] or "").strip(),
                start=start,
                end=end,
            )
        )
    for site_windows in windows.values():
        site_windows.sort(key=lambda window: (window.start, window.end, window.ticket))
    return windows
