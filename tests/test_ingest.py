"""Tests for the streaming CSV reader and config loading."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.config import load_config  # noqa: E402
from noc.ingest import iter_readings, load_cells, load_windows  # noqa: E402

HEADER = (
    "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,"
    "rrc_conn,drop_calls,call_attempts,avail_sec\n"
)
ROOT = Path(__file__).resolve().parents[1]


def write_csv(tmp_path: Path, name: str, body: str, header: str = HEADER) -> Path:
    path = tmp_path / name
    path.write_text(header + body, encoding="utf-8")
    return path


def test_iter_readings_parses_rows_and_empty_prb_is_none(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        "kpi.csv",
        "1,2026-12-07T00:00:00Z,C1,1000,42.5,10,0,10,300\n"
        "2,2026-12-07T00:05:00Z,C1,2000,,10,0,10,300\n",
    )

    readings = list(iter_readings(path))

    assert [r.ingest_seq for r in readings] == [1, 2]
    assert all(r.ts.tzinfo is not None and r.ts.utcoffset() == timezone.utc.utcoffset(None) for r in readings)
    assert readings[0].ts == datetime(2026, 12, 7, tzinfo=timezone.utc)
    assert readings[0].prb_util == 42.5
    assert readings[1].prb_util is None
    assert readings[1].dl_bytes_total == 2000


def test_iter_readings_streams_and_does_not_read_whole_file(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        "kpi.csv",
        "1,2026-12-07T00:00:00Z,C1,1000,1.0,10,0,10,300\n"
        "2,not-a-time,C1,1000,1.0,10,0,10,300\n",
    )

    stream = iter_readings(path)

    # Only the first row is needed, so the malformed second row is never parsed.
    first = next(stream)
    assert first.ingest_seq == 1
    with pytest.raises(ValueError):
        next(stream)


def test_malformed_row_raises_with_line_number(tmp_path: Path) -> None:
    path = write_csv(tmp_path, "kpi.csv", "1,2026-12-07T00:00:00Z,C1,NaN,1.0,10,0,10,300\n")

    with pytest.raises(ValueError) as excinfo:
        list(iter_readings(path))

    assert "kpi.csv:2" in str(excinfo.value)
    assert "dl_bytes_total" in str(excinfo.value)


def test_missing_column_raises(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        "kpi.csv",
        "1,2026-12-07T00:00:00Z,C1,1000,1.0,10,0,10\n",
        header=HEADER.replace(",avail_sec", ""),
    )

    with pytest.raises(ValueError) as excinfo:
        list(iter_readings(path))

    assert "avail_sec" in str(excinfo.value)


def test_load_cells(tmp_path: Path) -> None:
    path = tmp_path / "cells.csv"
    path.write_text(
        "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
        "C1,S1,North,Nokia,2100,ACTIVE,\n"
        "C2,S1,North,Nokia,1800,DECOMMISSIONED,2026-12-07T18:00:00Z\n",
        encoding="utf-8",
    )

    cells = load_cells(path)

    assert set(cells) == {"C1", "C2"}
    assert cells["C1"].decommissioned_at is None
    assert cells["C2"].decommissioned_at == datetime(2026, 12, 7, 18, tzinfo=timezone.utc)
    assert cells["C1"].band_mhz == 2100


def test_load_windows_converts_ist_to_utc(tmp_path: Path) -> None:
    # 2026-12-08 02:00 IST == 2026-12-07 20:30Z
    path = tmp_path / "maintenance.csv"
    path.write_text(
        "ticket,site_id,activity,start_ist,end_ist\n"
        "T1,S1,RRU swap,2026-12-08 02:00,2026-12-08 03:00\n",
        encoding="utf-8",
    )

    windows = load_windows(path)

    assert set(windows) == {"S1"}
    window = windows["S1"][0]
    assert window.start == datetime(2026, 12, 7, 20, 30, tzinfo=timezone.utc)
    assert window.end == datetime(2026, 12, 7, 21, 30, tzinfo=timezone.utc)
    assert window.start.tzinfo is not None
    assert window.ticket == "T1"


def test_load_windows_rejects_end_before_start(tmp_path: Path) -> None:
    path = tmp_path / "maintenance.csv"
    path.write_text(
        "ticket,site_id,activity,start_ist,end_ist\n"
        "T1,S1,RRU swap,2026-12-08 03:00,2026-12-08 02:00\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        load_windows(path)


def test_load_config() -> None:
    config = load_config(ROOT / "config.yaml")

    assert config.interval_minutes == 5
    assert config.min_consecutive_down == 2
    assert config.workers == 4
    assert config.handover_ref == "NOC-5346"
    assert config.bytes_per_gb == 1_000_000_000
    assert config.sleeping_cells.min_intervals > 0
