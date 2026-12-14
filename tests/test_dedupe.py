"""Tests for duplicate resolution."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.dedupe import resolve_duplicates  # noqa: E402
from noc.models import Reading  # noqa: E402

TS = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
TS2 = datetime(2026, 12, 7, 0, 5, tzinfo=timezone.utc)


def reading(seq: int, ts: datetime = TS, cell_id: str = "C1", prb_util: float | None = 10.0) -> Reading:
    return Reading(
        ingest_seq=seq,
        ts=ts,
        cell_id=cell_id,
        dl_bytes_total=seq * 100,
        prb_util=prb_util,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=300,
    )


def test_higher_seq_first_wins() -> None:
    clean = resolve_duplicates([reading(20), reading(3)])

    assert len(clean) == 1
    assert clean[("C1", TS)].ingest_seq == 20


def test_higher_seq_last_wins() -> None:
    clean = resolve_duplicates([reading(3), reading(20)])

    assert len(clean) == 1
    assert clean[("C1", TS)].ingest_seq == 20


def test_seq_compared_as_int() -> None:
    # "9" sorts after "20" as text, but 20 > 9 as an int.
    newer = Reading(
        ingest_seq=int("20"),
        ts=TS,
        cell_id="C1",
        dl_bytes_total=2000,
        prb_util=1.0,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=300,
    )
    older = Reading(
        ingest_seq=int("9"),
        ts=TS,
        cell_id="C1",
        dl_bytes_total=900,
        prb_util=1.0,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=300,
    )

    clean = resolve_duplicates([older, newer])

    assert clean[("C1", TS)].ingest_seq == 20


def test_missing_prb_is_kept() -> None:
    clean = resolve_duplicates([reading(5, prb_util=None)])

    assert len(clean) == 1
    assert clean[("C1", TS)].prb_util is None


def test_missing_prb_kept_when_it_has_the_highest_seq() -> None:
    clean = resolve_duplicates([reading(5, prb_util=12.0), reading(7, prb_util=None)])

    assert clean[("C1", TS)].ingest_seq == 7
    assert clean[("C1", TS)].prb_util is None


def test_different_cells_and_times_are_separate() -> None:
    clean = resolve_duplicates([reading(1), reading(2, ts=TS2), reading(3, cell_id="C2")])

    assert set(clean) == {("C1", TS), ("C1", TS2), ("C2", TS)}
