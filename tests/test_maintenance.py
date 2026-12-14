"""Tests for planned vs unplanned classification."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from noc.maintenance import classify  # noqa: E402
from noc.models import Incident, Window  # noqa: E402

START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
WINDOW_START = START + timedelta(hours=2)
WINDOW_END = START + timedelta(hours=4)


def incident(start_min: int, end_min: int) -> Incident:
    start = START + timedelta(minutes=start_min)
    end = START + timedelta(minutes=end_min)
    return Incident(
        incident_id="INC-0001",
        site_id="S1",
        cell_ids=("C1",),
        start=start,
        end=end,
        duration_min=int((end - start).total_seconds() // 60),
        classification="UNPLANNED",
        n_cells=1,
    )


def window() -> Window:
    return Window(
        ticket="CHG-62263",
        site_id="S1",
        activity="RRU swap",
        start=WINDOW_START,
        end=WINDOW_END,
    )


def test_incident_fully_inside_window_is_planned() -> None:
    result = classify(incident(150, 210), [window()])

    assert result.classification == "PLANNED"
    assert result.ticket == "CHG-62263"


def test_incident_starting_before_window_is_unplanned() -> None:
    # Window starts at 02:00; the incident starts at 01:55.
    result = classify(incident(115, 130), [window()])

    assert result.classification == "UNPLANNED"
    assert result.ticket is None


def test_incident_ending_after_window_is_unplanned() -> None:
    result = classify(incident(230, 250), [window()])

    assert result.classification == "UNPLANNED"
    assert result.ticket is None
