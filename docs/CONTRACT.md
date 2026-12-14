# CONTRACT (shared by both agents — do not change without telling the other)

## Facts about the data
- kpi_5min.csv columns: ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec
- ts is UTC ISO ("2026-12-07T00:00:00Z"), 5-minute grid, 576 intervals, 480 cells.
- cells.csv columns: cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at (UTC).
- maintenance.csv columns: ticket,site_id,activity,start_ist,end_ist. Times are IST (UTC+5:30)
  and MUST be converted to UTC. Naive comparison with ts is a bug.
- prb_util can be empty -> None. Never treat as 0.
- prb_util units differ by vendor: CHARLIE sends a 0-1 ratio, ALPHA and BRAVO send a percentage.
  iter_readings normalises CHARLIE values to a percentage (x100) when it parses a row, so every
  Reading holds a percentage. An empty value stays None.
- All datetimes inside the code are timezone-aware UTC.

## Interfaces (src/noc/)
models.py:
  @dataclass(frozen=True) Reading: ingest_seq:int, ts:datetime, cell_id:str, dl_bytes_total:int,
    prb_util:float|None, rrc_conn:int, drop_calls:int, call_attempts:int, avail_sec:int
  @dataclass(frozen=True) Cell: cell_id, site_id, cluster, vendor, band_mhz, status, decommissioned_at:datetime|None
  @dataclass(frozen=True) Window: ticket, site_id, activity, start:datetime, end:datetime  (UTC)
  @dataclass Incident: incident_id:str, site_id:str, cell_ids:tuple[str,...] (sorted), start:datetime,
    end:datetime (EXCLUSIVE: last down interval start + 5 min), duration_min:int, classification:str
    ("PLANNED"|"UNPLANNED"), n_cells:int, evidence:list[dict], ticket:str|None
config.py: dataclass Config loaded from config.yaml: interval_minutes=5, min_consecutive_down=2,
  workers=4, handover_ref="NOC-5346", bytes_per_gb=1_000_000_000, sleeping-cell thresholds.
ingest.py:   iter_readings(path, vendor_by_cell) -> Iterator[Reading]   (streaming, csv module, no pandas;
             vendor_by_cell: cell_id -> vendor string or Cell, used to scale CHARLIE prb_util to percent)
             load_cells(path) -> dict[str, Cell];  load_windows(path) -> dict[str, list[Window]]
dedupe.py:   resolve_duplicates(readings: Iterable[Reading]) -> dict[tuple[str, datetime], Reading]
             (keep max ingest_seq per (cell_id, ts))
ordering.py: build_series(clean: Iterable[Reading]) -> dict[str, list[Reading]]  (sorted by ts per cell)
traffic.py:  compute_traffic(series: list[Reading]) -> list[int]   (aligned to series; first = 0;
             cur>=prev -> cur-prev; cur<prev -> cur; previous = previous AVAILABLE reading of same cell)
incidents.py: find_cell_runs(series, interval_minutes, min_consecutive) -> list[CellRun]
              consolidate(runs: Iterable[CellRun]) -> list[Incident]  (merge per site only when time ranges overlap)
maintenance.py: classify(incident, windows_for_site) -> Incident  (PLANNED only if window.start<=start and end<=window.end)

## Rules
- DOWN only when avail_sec == 0. A missing interval is MISSING and BREAKS a down run.
- Incident needs >=2 consecutive 5-minute down intervals for one cell.
- Rules live in ONE place each (traffic.py, incidents.py, maintenance.py). Nobody re-implements them.
- Every JSON response has top-level "handover_ref": "NOC-5346", added by middleware only.

## Output files written by the pipeline (data/output/)
clean_summary.json   {rows_read, clean_readings, duplicates_removed, late_rows, dedupe_seconds, ...}
traffic_per_cell.json {cell_id: bytes}
prb_summary.json     {sum, count, mean}
status_matrix.json   {cell_id: string of 576 chars, 'U' up, 'D' down, 'M' missing, 'P' partial availability}
incidents.json       list of Incident dicts
sleeping_cells.json  list of {cell_id, site_id, reasons, evidence}
evaluation.json      {A1..A7, A6/A7 = "PENDING"}
benchmark.json       list of {workers, rows, seconds, rows_per_sec, env}

- prb_util scale differs by vendor (data dictionary is WRONG here: it says BRAVO sends a 0-1 ratio;
  the data shows CHARLIE does). ALPHA and BRAVO send percent (0-100). CHARLIE sends a 0-1 ratio.
  Normalise at ingest: if vendor == "CHARLIE": prb_pct = prb_util * 100. Empty stays None.
  The normalised value is what every consumer (A4, sleeping cells, dashboard) sees.
- Output contract addendum from the data dictionary: every JSON document must include top-level
  "handover_ref": "NOC-5346".
- Maintenance windows are approved, not proof of work. Classification only checks the incident
  falls fully inside the window; never assume an outage happened because a window exists.