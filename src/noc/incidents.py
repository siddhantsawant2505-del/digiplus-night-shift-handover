"""Cell down runs and site-level incident consolidation."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .models import Incident, Reading


@dataclass(frozen=True)
class CellRun:
    """A streak of consecutive down intervals for one cell.

    ``end_exclusive`` is the start of the interval after the last down
    interval, so ``end_exclusive - start`` is the down duration.
    """

    site_id: str
    cell_id: str
    start: datetime
    end_exclusive: datetime
    n_intervals: int
    evidence: tuple[tuple[datetime, int], ...] = field(default_factory=tuple)


def find_cell_runs(
    series: list[Reading],
    interval_minutes: int,
    min_consecutive: int,
    site_id: str | None = None,
) -> list[CellRun]:
    """Find down runs in one cell's readings (sorted by ts, after dedupe).

    A reading is down only when avail_sec == 0. A run needs readings that are
    exactly ``interval_minutes`` apart, so a missing interval ends the run. A
    reading with avail_sec > 0 also ends the run. Only runs with at least
    ``min_consecutive`` intervals are returned.
    """
    readings = list(series)
    if not readings:
        return []

    step = timedelta(minutes=interval_minutes)
    cell_id = readings[0].cell_id
    site = site_id if site_id is not None else ""
    runs: list[CellRun] = []
    streak: list[Reading] = []

    def close_streak() -> None:
        if len(streak) >= min_consecutive:
            runs.append(
                CellRun(
                    site_id=site,
                    cell_id=cell_id,
                    start=streak[0].ts,
                    end_exclusive=streak[-1].ts + step,
                    n_intervals=len(streak),
                    evidence=tuple((reading.ts, reading.avail_sec) for reading in streak),
                )
            )
        streak.clear()

    for reading in readings:
        if reading.cell_id != cell_id:
            raise ValueError(
                f"find_cell_runs got more than one cell: {cell_id!r} and {reading.cell_id!r}"
            )
        if reading.avail_sec != 0:
            close_streak()
            continue
        if streak and reading.ts - streak[-1].ts != step:
            # A missing interval breaks the down run.
            close_streak()
        streak.append(reading)
    close_streak()
    return runs


@dataclass
class _Group:
    start: datetime
    end: datetime
    runs: list[CellRun]


def _build_incident(site_id: str, group: _Group, incident_id: str) -> Incident:
    per_cell: dict[str, list[tuple[datetime, int]]] = {}
    for run in group.runs:
        per_cell.setdefault(run.cell_id, []).extend(run.evidence)

    cell_ids = tuple(sorted(per_cell))
    evidence = [
        {
            "cell_id": cell_id,
            "n_intervals": len(per_cell[cell_id]),
            "down_intervals": [
                {"ts": ts.isoformat(), "avail_sec": avail_sec}
                for ts, avail_sec in sorted(per_cell[cell_id])
            ],
        }
        for cell_id in cell_ids
    ]

    return Incident(
        incident_id=incident_id,
        site_id=site_id,
        cell_ids=cell_ids,
        start=group.start,
        end=group.end,
        duration_min=int((group.end - group.start).total_seconds() // 60),
        classification="UNPLANNED",
        n_cells=len(cell_ids),
        evidence=evidence,
        ticket=None,
    )


def consolidate(runs: list[CellRun]) -> list[Incident]:
    """Merge overlapping runs per site into Incidents.

    Runs merge only when their time ranges overlap (start < other end).
    Touching ranges (start == other end) stay separate. Ids are deterministic:
    INC-0001, INC-0002, ... ordered by start, then site.
    """
    by_site: dict[str, list[CellRun]] = {}
    for run in runs:
        by_site.setdefault(run.site_id, []).append(run)

    groups: list[tuple[str, _Group]] = []
    for site_id, site_runs in by_site.items():
        ordered = sorted(site_runs, key=lambda run: (run.start, run.end_exclusive, run.cell_id))
        current: _Group | None = None
        for run in ordered:
            if current is not None and run.start < current.end:
                current.end = max(current.end, run.end_exclusive)
                current.runs.append(run)
            else:
                current = _Group(start=run.start, end=run.end_exclusive, runs=[run])
                groups.append((site_id, current))

    groups.sort(key=lambda item: (item[1].start, item[0]))
    return [
        _build_incident(site_id, group, f"INC-{index:04d}")
        for index, (site_id, group) in enumerate(groups, start=1)
    ]
