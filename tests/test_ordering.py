"""Tests for per-cell ordering."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.models import Reading  # noqa: E402
from noc.ordering import build_series  # noqa: E402

START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)


def reading(ts: datetime, cell_id: str = "C1", seq: int = 1) -> Reading:
    return Reading(
        ingest_seq=seq,
        ts=ts,
        cell_id=cell_id,
        dl_bytes_total=1000,
        prb_util=1.0,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=300,
    )


def test_late_row_goes_to_chronological_place() -> None:
    late = START + timedelta(minutes=5)
    series = build_series([reading(START), reading(START + timedelta(minutes=10)), reading(late)])

    assert [r.ts for r in series["C1"]] == [
        START,
        START + timedelta(minutes=5),
        START + timedelta(minutes=10),
    ]


def test_series_are_split_per_cell() -> None:
    series = build_series(
        [
            reading(START + timedelta(minutes=5), cell_id="C1"),
            reading(START, cell_id="C2"),
            reading(START, cell_id="C1"),
        ]
    )

    assert set(series) == {"C1", "C2"}
    assert [r.ts for r in series["C1"]] == [START, START + timedelta(minutes=5)]
    assert [r.ts for r in series["C2"]] == [START]


def test_empty_input_gives_empty_result() -> None:
    assert build_series([]) == {}
