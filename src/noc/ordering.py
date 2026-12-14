"""Per-cell ordering of clean readings."""

from __future__ import annotations

from typing import Iterable

from .models import Reading


def build_series(clean: Iterable[Reading]) -> dict[str, list[Reading]]:
    """Group readings by cell and sort each list by ts.

    A late row goes to its chronological place, not to the end.
    """
    series: dict[str, list[Reading]] = {}
    for reading in clean:
        series.setdefault(reading.cell_id, []).append(reading)
    for readings in series.values():
        readings.sort(key=lambda reading: reading.ts)
    return series
