"""Duplicate resolution: keep the highest ingest_seq per (cell_id, ts)."""

from __future__ import annotations

from datetime import datetime
from typing import Iterable

from .models import Reading


def resolve_duplicates(readings: Iterable[Reading]) -> dict[tuple[str, datetime], Reading]:
    """Return one reading per (cell_id, ts), keeping the highest ingest_seq.

    ingest_seq is compared as an int. A reading is never dropped because
    prb_util is None.
    """
    best: dict[tuple[str, datetime], Reading] = {}
    for reading in readings:
        key = (reading.cell_id, reading.ts)
        current = best.get(key)
        if current is None or int(reading.ingest_seq) > int(current.ingest_seq):
            best[key] = reading
    return best
