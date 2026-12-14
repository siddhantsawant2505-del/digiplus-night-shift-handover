"""Tests for down-run detection and site consolidation."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.incidents import CellRun, consolidate, find_cell_runs  # noqa: E402
from noc.models import Reading  # noqa: E402

START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
STEP = timedelta(minutes=5)


def reading(minutes: int, avail_sec: int = 300, cell_id: str = "C1") -> Reading:
    return Reading(
        ingest_seq=minutes,
        ts=START + timedelta(minutes=minutes),
        cell_id=cell_id,
        dl_bytes_total=1000,
        prb_util=1.0,
        rrc_conn=1,
        drop_calls=0,
        call_attempts=1,
        avail_sec=avail_sec,
    )


def run(cell_id: str, start_min: int, end_min: int, site_id: str = "S1") -> CellRun:
    """A synthetic run from start_min to end_min (exclusive)."""
    count = int((end_min - start_min) / 5)
    return CellRun(
        site_id=site_id,
        cell_id=cell_id,
        start=START + timedelta(minutes=start_min),
        end_exclusive=START + timedelta(minutes=end_min),
        n_intervals=count,
        evidence=tuple(
            (START + timedelta(minutes=start_min + 5 * i), 0) for i in range(count)
        ),
    )


def test_single_down_interval_is_not_an_incident() -> None:
    series = [reading(0), reading(5, avail_sec=0), reading(10)]

    assert find_cell_runs(series, 5, 2) == []


def test_two_consecutive_down_intervals_are_an_incident() -> None:
    series = [reading(0), reading(5, avail_sec=0), reading(10, avail_sec=0), reading(15)]

    runs = find_cell_runs(series, 5, 2, site_id="S1")

    assert len(runs) == 1
    assert runs[0].start == START + timedelta(minutes=5)
    assert runs[0].end_exclusive == START + timedelta(minutes=15)
    assert runs[0].n_intervals == 2
    assert runs[0].site_id == "S1"


def test_missing_interval_splits_the_down_streak() -> None:
    # 00:00 and 00:05 down, 00:10 missing, 00:15 and 00:20 down.
    series = [
        reading(0, avail_sec=0),
        reading(5, avail_sec=0),
        reading(15, avail_sec=0),
        reading(20, avail_sec=0),
    ]

    runs = find_cell_runs(series, 5, 2)

    assert len(runs) == 2
    assert [r.n_intervals for r in runs] == [2, 2]
    assert runs[0].end_exclusive == START + timedelta(minutes=10)
    assert runs[1].start == START + timedelta(minutes=15)


def test_overlapping_cells_on_one_site_merge() -> None:
    runs = [run("C1", 0, 20), run("C2", 10, 30)]

    incidents = consolidate(runs)

    assert len(incidents) == 1
    incident = incidents[0]
    assert incident.incident_id == "INC-0001"
    assert incident.site_id == "S1"
    assert incident.cell_ids == ("C1", "C2")
    assert incident.n_cells == 2
    assert incident.start == START
    assert incident.end == START + timedelta(minutes=30)
    assert incident.duration_min == 30
    assert [item["cell_id"] for item in incident.evidence] == ["C1", "C2"]
    assert len(incident.evidence[0]["down_intervals"]) == 4


def test_touching_runs_do_not_merge() -> None:
    runs = [run("C1", 0, 10), run("C2", 10, 20)]

    incidents = consolidate(runs)

    assert len(incidents) == 2
    assert [i.incident_id for i in incidents] == ["INC-0001", "INC-0002"]
    assert [i.start for i in incidents] == [START, START + timedelta(minutes=10)]
