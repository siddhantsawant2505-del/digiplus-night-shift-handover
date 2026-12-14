"""Downlink traffic per interval, computed from the counter total."""

from __future__ import annotations

from .models import Reading


def compute_traffic(series: list[Reading]) -> list[int]:
    """Return per-interval bytes for one cell, aligned to the input series.

    The first reading gives 0 because there is no previous counter value.
    If the counter grew, the interval has grew - prev. If it went down, the
    counter reset, so the interval has the current value. The result is never
    negative.

    ``series`` must be one cell's readings, sorted by ts after dedupe
    (see ordering.build_series).
    """
    traffic: list[int] = []
    previous: Reading | None = None
    for reading in series:
        if previous is None:
            traffic.append(0)
        else:
            current_value = int(reading.dl_bytes_total)
            previous_value = int(previous.dl_bytes_total)
            if current_value >= previous_value:
                traffic.append(current_value - previous_value)
            else:
                traffic.append(max(current_value, 0))
        previous = reading
    return traffic
