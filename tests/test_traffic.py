"""Tests for the downlink traffic counter logic."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.models import Reading  # noqa: E402
from noc.ordering import build_series  # noqa: E402
from noc.traffic import compute_traffic  # noqa: E402

START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)


def reading(minutes: int, total: int, cell_id: str = "C1", seq: int = 1) -> Reading:
    return Reading(
        ingest_seq=seq,
        ts=START + timedelta(minutes=minutes),
        cell_id=cell_id,
        dl_bytes_total=total,
        prb_util=1.0,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=300,
    )


def test_first_reading_is_zero() -> None:
    traffic = compute_traffic([reading(0, 1_000_000), reading(5, 1_400_000)])

    assert traffic[0] == 0
    assert traffic == [0, 400_000]


def test_counter_reset_uses_current_value() -> None:
    traffic = compute_traffic([reading(0, 5_000), reading(5, 7_000), reading(10, 300), reading(15, 800)])

    assert traffic == [0, 2_000, 300, 500]
    assert all(value >= 0 for value in traffic)


def test_late_reading_order_changes_the_diff() -> None:
    late = reading(5, 200)

    ordered = build_series([reading(0, 100), reading(10, 300), late])["C1"]
    assert compute_traffic(ordered) == [0, 100, 100]

    # The same readings in arrival order (late row last) give a different result.
    assert compute_traffic([reading(0, 100), reading(10, 300), late]) == [0, 200, 200]
