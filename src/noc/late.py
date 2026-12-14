"""Merge late-arriving readings into the saved per-cell clean series.

Late rows arrive in a second CSV file with the same columns as kpi_5min.csv.
They are parsed by ``ingest.iter_readings`` first, so CHARLIE prb_util values
are already percentages when they reach this module. This module never scales
prb_util again.

Rule R1: for one (cell_id, ts), keep the reading with the HIGHER ingest_seq.
A late row is not automatically the winner; a row with a lower ingest_seq is
dropped.

The saved series lives in ``<state_dir>/clean_series.json``. The merge never
writes to that folder. The caller decides what to save.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, NamedTuple

from .dedupe import resolve_duplicates
from .models import Reading

SERIES_FILE = "clean_series.json"

# Same names as the kpi_5min.csv header, so a saved row can be read by eye.
COLUMNS = (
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


class LateMergeResult(NamedTuple):
    """What a late merge changed.

    ``dirty_cell_ids`` is sorted. ``series`` holds the full updated series of
    each dirty cell only; a clean cell keeps its old series in the state file.
    """

    dirty_cell_ids: tuple[str, ...]
    series: dict[str, list[Reading]]


def series_path(state_dir: str | Path) -> Path:
    """Return the path of the saved clean series file."""
    return Path(state_dir) / SERIES_FILE


def _format_ts(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_ts(text: str, where: str) -> datetime:
    value = str(text).strip()
    if value.endswith("Z") or value.endswith("z"):
        value = value[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f"{where}: bad ts {text!r}") from None
    if parsed.tzinfo is None:
        raise ValueError(f"{where}: ts {text!r} has no timezone")
    return parsed.astimezone(timezone.utc)


def _to_dict(reading: Reading) -> dict[str, Any]:
    return {
        "ingest_seq": reading.ingest_seq,
        "ts": _format_ts(reading.ts),
        "cell_id": reading.cell_id,
        "dl_bytes_total": reading.dl_bytes_total,
        "prb_util": reading.prb_util,
        "rrc_conn": reading.rrc_conn,
        "drop_calls": reading.drop_calls,
        "call_attempts": reading.call_attempts,
        "avail_sec": reading.avail_sec,
    }


def _from_dict(row: dict[str, Any], where: str) -> Reading:
    missing = [name for name in COLUMNS if name not in row]
    if missing:
        raise ValueError(f"{where}: missing keys {missing}")
    prb_raw = row["prb_util"]
    return Reading(
        ingest_seq=int(row["ingest_seq"]),
        ts=_parse_ts(row["ts"], where),
        cell_id=str(row["cell_id"]),
        dl_bytes_total=int(row["dl_bytes_total"]),
        prb_util=None if prb_raw is None else float(prb_raw),
        rrc_conn=int(row["rrc_conn"]),
        drop_calls=int(row["drop_calls"]),
        call_attempts=int(row["call_attempts"]),
        avail_sec=int(row["avail_sec"]),
    )


def read_clean_series(state_dir: str | Path) -> dict[str, list[Reading]]:
    """Read the saved clean series. A missing file means no saved state."""
    path = series_path(state_dir)
    if not path.is_file():
        return {}
    with open(path, "r", encoding="utf-8") as handle:
        raw = json.load(handle)
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top level must be a mapping of cell_id to rows")
    series: dict[str, list[Reading]] = {}
    for cell_id in sorted(raw):
        rows = raw[cell_id]
        if not isinstance(rows, list):
            raise ValueError(f"{path}: cell {cell_id!r} must hold a list of rows")
        readings = [_from_dict(row, f"{path}:{cell_id}") for row in rows]
        readings.sort(key=lambda reading: reading.ts)
        series[str(cell_id)] = readings
    return series


def write_clean_series(state_dir: str | Path, series: dict[str, list[Reading]]) -> Path:
    """Write exactly the mapping you pass, sorted by ts. Returns the file path.

    This is a full replace, not a merge. Read the old series first when you
    want to keep cells that you do not pass here.
    """
    path = series_path(state_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, list[dict[str, Any]]] = {}
    for cell_id in sorted(series):
        readings = sorted(series[cell_id], key=lambda reading: reading.ts)
        payload[str(cell_id)] = [_to_dict(reading) for reading in readings]
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)
    return path


def merge_late_rows(
    state_dir: str | Path,
    late_readings: Iterable[Reading],
) -> LateMergeResult:
    """Merge late readings into the saved series and report what changed.

    Each late row goes to its chronological place in its cell's series. R1
    decides the winner per (cell_id, ts): the higher ingest_seq wins, so a late
    row with a lower seq is dropped and its cell stays clean.

    A cell is dirty when a row was inserted or replaced. Only dirty cells are
    returned with a full series. The files in ``state_dir`` are never written.
    """
    baseline = read_clean_series(state_dir)

    # Collapse the late rows first, with the same R1 rule.
    candidates = resolve_duplicates(late_readings)

    dirty: list[str] = []
    updated: dict[str, list[Reading]] = {}

    for (cell_id, ts) in sorted(candidates, key=lambda key: (key[0], key[1])):
        new_reading = candidates[(cell_id, ts)]
        old_rows = updated.get(cell_id)
        if old_rows is None:
            old_rows = list(baseline.get(cell_id, []))
        by_ts = {reading.ts: reading for reading in old_rows}

        current = by_ts.get(ts)
        if current is not None and int(new_reading.ingest_seq) <= int(current.ingest_seq):
            continue

        by_ts[ts] = new_reading
        merged = sorted(by_ts.values(), key=lambda reading: reading.ts)
        updated[cell_id] = merged
        if cell_id not in dirty:
            dirty.append(cell_id)

    dirty.sort()
    return LateMergeResult(tuple(dirty), updated)
