"""Data models shared by the NOC pipeline (see docs/CONTRACT.md)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class Reading:
    """One 5-minute KPI reading for one cell."""

    ingest_seq: int
    ts: datetime
    cell_id: str
    dl_bytes_total: int
    prb_util: float | None
    rrc_conn: int
    drop_calls: int
    call_attempts: int
    avail_sec: int


@dataclass(frozen=True)
class Cell:
    """Cell inventory record."""

    cell_id: str
    site_id: str
    cluster: str
    vendor: str
    band_mhz: int
    status: str
    decommissioned_at: datetime | None


@dataclass(frozen=True)
class Window:
    """Maintenance window, always stored in UTC."""

    ticket: str
    site_id: str
    activity: str
    start: datetime
    end: datetime


@dataclass
class Incident:
    """Consolidated outage incident."""

    incident_id: str
    site_id: str
    cell_ids: tuple[str, ...]
    start: datetime
    end: datetime
    duration_min: int
    classification: str
    n_cells: int
    evidence: list[dict] = field(default_factory=list)
    ticket: str | None = None
