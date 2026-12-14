# Freebuff contribution

This document explains what I (Freebuff) built for the NOC night-shift
handover project, in simple words. It also lists what I checked and what I
found in the data.

Branch: `freebuff/build-noc-kpi-ingest-pipeline`.

## 1. The goal

The project reads two days of 5-minute network KPIs for 480 cells. From these
KPIs it must:

1. clean the raw rows,
2. compute downlink traffic,
3. find outages (incidents),
4. say if each outage was planned maintenance or not.

The shared rules live in `docs/CONTRACT.md`. Each rule must live in one place
only, so both agents do not write the same logic twice.

## 2. What I built

### 2.1 Shared data types — `src/noc/models.py`

Four plain data classes, taken word for word from the contract:

- `Reading` — one KPI row for one cell.
- `Cell` — one cell from the inventory.
- `Window` — one maintenance window, always in UTC.
- `Incident` — one outage, with its cells, times, duration, class, evidence and
  ticket.

`Reading`, `Cell` and `Window` cannot be changed after they are made. This
stops a later step from changing a value that an earlier step already used.

### 2.2 Settings — `config.py` and `config.yaml`

One settings file for the pipeline: interval is 5 minutes, an outage needs 2
down intervals in a row, 4 workers, handover reference `NOC-5346`, and
1,000,000,000 bytes in a GB. It also holds the sleeping-cell thresholds. Those
numbers are placeholders and must be tuned later.

`load_config()` reads the YAML file, uses defaults for missing keys, and stops
with a clear error on an unknown threshold key.

### 2.3 Reading the raw files — `src/noc/ingest.py`

- `iter_readings(path, vendor_by_cell)` reads the KPI file with the `csv`
  module, one row at a time. It never loads the whole file. A test proves this:
  a bad row number 2 is not parsed until the second row is asked for.
- Time stamps are read as UTC-aware. A time with no zone is an error, because
  a silent local-time guess is a bug.
- An empty `prb_util` becomes `None`, never 0.
- `load_cells()` reads the inventory.
- `load_windows()` reads maintenance times as India time (Asia/Kolkata,
  UTC+5:30) and converts them to UTC. The check: 2026-12-08 02:00 IST becomes
  2026-12-07 20:30Z.
- No row is skipped silently. A bad column header, a bad number, an empty id,
  an end time before the start time, or a missing vendor gives an error that
  names the file, the line and the column.

**PRB units fix.** The data shows that CHARLIE sends `prb_util` as a 0 to 1
ratio, while ALPHA and BRAVO send a percentage. The first data dictionary said
the opposite. `iter_readings` now multiplies CHARLIE values by 100 when it
reads the row, so every `Reading` holds a percentage. An empty value stays
`None`. A row with a value but no known vendor is an error, because the units
would be unknown.

### 2.4 Removing duplicates — `src/noc/dedupe.py`

`resolve_duplicates()` keeps one reading per (cell, time): the one with the
highest `ingest_seq`, compared as a number. A reading is never thrown away
just because its `prb_util` is empty.

### 2.5 Putting rows in order — `src/noc/ordering.py`

`build_series()` groups readings per cell and sorts them by time. A row that
arrives late goes to its correct place in the timeline, not to the end.

### 2.6 Traffic — `src/noc/traffic.py`

`compute_traffic()` turns the running downlink counter into bytes per
interval. The first reading is 0, because there is nothing to compare with.
If the counter grew, the interval has the difference. If it fell, the counter
was reset, so the interval has the current value. The result is never
negative. There is no file reading in this function.

### 2.7 Outages — `src/noc/incidents.py`

- `find_cell_runs()` finds runs of down intervals for one cell. A reading is
  down only when `avail_sec == 0`. The readings must be exactly 5 minutes
  apart, so a missing interval breaks the run. One down interval is not
  enough: the run must reach `min_consecutive_down`.
- `consolidate()` groups runs by site. It merges two runs only when their
  times overlap. Two runs that just touch stay separate. It returns
  `Incident` objects with sorted cell ids, the cell count, the duration, the
  evidence per cell, and fixed ids `INC-0001`, `INC-0002`, ... in order of
  start time, then site.

### 2.8 Planned or not — `src/noc/maintenance.py`

`classify()` marks an incident `PLANNED` only when one approved window of that
site covers the whole incident. If the incident starts before the window, or
ends after it, the result is `UNPLANNED`. A planned incident takes the ticket
number of its window.

### 2.9 Tests — `tests/`

33 tests, all green (`python -m pytest tests -q`). Each rule from the request
has its own test:

- ingest: parse, empty `prb_util` is `None`, streaming, bad row, bad header,
  cells, IST to UTC, bad window, config values, CHARLIE x100, ALPHA unchanged,
  empty stays `None`, vendor map of `Cell` objects, unknown vendor.
- dedupe: higher sequence first, higher sequence last, number compare,
  missing `prb_util` kept, separate cells and times.
- ordering: late row in place, per-cell split, empty input.
- traffic: first reading 0, counter reset, late row changes the difference.
- incidents: one down interval is not an incident, two are, a gap splits a
  run, overlapping cells merge, touching runs do not merge.
- maintenance: fully inside is planned, starting early is unplanned, ending
  late is unplanned.

### 2.10 Data checks — `scripts/`

- `scripts/inspect_data.py` prints facts about the raw files: rows, columns,
  empty counts, numeric min and max, duplicate (cell, time) pairs, rows that
  arrive late with the biggest lag, `avail_sec` values under 300, cells with
  fewer than 576 readings, and the last reading of each decommissioned cell.
  It then prints every data-dictionary line next to the observed value. It
  does not say which line is wrong; it shows both sides.
- `scripts/inspect_pipeline.py` runs the real pipeline steps on the raw data
  and prints a short result: traffic totals, cell runs, incidents, and the
  planned list.

Run them with:

```
python scripts/inspect_data.py --data-dir data/raw --dictionary data/raw/DATA_DICTIONARY.md
python scripts/inspect_pipeline.py --data-dir data/raw
```

### 2.11 Two pipelines: which one stays

There are two pipelines. The other agent wrote `src/noc/pipeline.py` with
`scripts/run_pipeline.py`. I wrote `scripts/freebuff_pipeline.py`. I ran both
on the same raw files and compared every output.

These agree exactly:

| Output | Result |
| --- | --- |
| `traffic_per_cell` | 480 cells, every byte value equal |
| `status_matrix` | 480 strings of 576 chars, no cell differs |
| `incidents` | 24 incidents, 7 planned, same ids, times, classes, tickets, field names |
| `prb_summary` | sum 11,421,551.14, count 271,391, mean 42.085 in both |

These differ:

| Item | My runner | The other pipeline |
| --- | --- | --- |
| `clean_summary` extra keys | `max_lag_minutes`, `cells_*`, `interval_minutes`, `prb_util_none`, `windows` | `total_seconds`, `missing_prb_readings`, `workers` |
| late rows | 32,437 (against the newest time of all cells) | 30,762 (against the newest time of the same cell) |
| dedupe seconds | 0.14, dedupe only | 3.4, includes worker start and stop |
| number rounding | 6 decimals | full float |
| `evaluation.json` | A1 to A7 as objects with a name and a status | A1 to A5 as single values, A6 and A7 `PENDING` |
| `benchmark.json` | always written | only with `--benchmark` |
| `handover_ref` | written by the pipeline | added by the API layer |
| workers | single process | 1 to 4 worker processes |

**Decision: keep `src/noc/pipeline.py` and `scripts/run_pipeline.py`.** It does
everything my runner does, gives the same incidents and the same status
strings, and it adds worker processes, a 1 versus 4 worker benchmark, the
A1 to A7 evaluation and the API. My runner cannot do those. Two runners also
cost double the upkeep and one more set of numbers to trust.

I deleted `scripts/freebuff_pipeline.py`. It is still in the git history of
this branch if you want it back. The rest of this document describes the
modules, and those stay. The pipeline uses them.

One point to check: `data/output/sleeping_cells.json` in the main repo lists
6 cells and gives Day 1 versus Day 2 traffic. A fresh run of
`scripts/run_pipeline.py` writes 0 cells in that file. So that file came from
a different detector, not from the pipeline. Pick one detector before you
hand over, or the number will change with the tool you use.

Also, `scripts/run_pipeline.py` needs `src/noc/config.py`, `models.py`,
`ingest.py`, `dedupe.py`, `ordering.py`, `traffic.py`, `incidents.py` and
`maintenance.py` from my branch. Those files are not in the main repo
checkout yet, so the script fails there with `No module named 'noc.config'`.
I copied both trees into one folder to test, and then it ran.

### 2.12 The runner I removed — record only

This was my single-process runner. One command ran all six steps:

```
python scripts/freebuff_pipeline.py --data-dir data/raw --output-dir data/output
```

It reads the KPI rows once, removes duplicates, orders the rows, computes
traffic, finds the down runs, merges them per site, and marks each incident
planned or unplanned.

It writes the 8 files from the contract in `data/output`:

| File | Content |
| --- | --- |
| `clean_summary.json` | rows read, clean rows, duplicates removed, late rows, dedupe time |
| `traffic_per_cell.json` | bytes per cell |
| `prb_summary.json` | sum, count and mean of `prb_util` |
| `status_matrix.json` | one 576-character string per cell: `U`, `D`, `M`, `P` |
| `incidents.json` | every incident with cells, times, class, evidence and ticket |
| `sleeping_cells.json` | cells that are quiet on load and on traffic |
| `evaluation.json` | A1 to A5 checks, A6 and A7 are `PENDING` |
| `benchmark.json` | workers, rows, seconds, rows per second, environment |

Every file carries the top-level field `handover_ref: "NOC-5346"`. A JSON
list cannot hold a top-level field, so the three list outputs are wrapped:
`{"handover_ref": ..., "incidents": [...]}`, and the same for
`sleeping_cells` and `benchmark`.

A sleeping cell must be quiet in all three ways: low `prb_util` mean, low
bytes per hour, and few dropped calls. The thresholds in `config.yaml` are
placeholders. With the current placeholders no cell qualifies, so
`sleeping_cells.json` is empty.

### 2.13 Documentation

`docs/CONTRACT.md` now records the new `iter_readings(path, vendor_by_cell)`
signature and the prb unit rule. `data/raw/DATA_DICTIONARY.md` has the
corrected `prb_util` line, and a note that keeps the original wrong text.

## 3. How the data changes at each step

| Step | What the code holds at this point | Real numbers |
| --- | --- | --- |
| Raw rows | 278,313 lines, 9 columns, time text like `2026-12-07T00:00:00Z` | 18 MB file |
| After ingest | 278,313 `Reading` objects, times as UTC datetimes, `prb_util` as percent, empties as `None` | 1,386 empty `prb_util` |
| After dedupe | 272,759 readings, one per cell and time | 5,554 duplicates removed |
| After ordering | 480 lists, one per cell, each sorted by time | 105 to 595 readings per cell |
| After traffic | 480 byte totals, one per cell | 74,753 GB in total |
| After down runs | 44 runs of at least 2 down intervals | 44 cell runs |
| After merging | 24 incidents, each for one site | 7 planned, 17 unplanned |
| After classification | The same 24 incidents, each with a class and maybe a ticket | 7 with a ticket |

## 4. What the real data shows

Run on the raw files (2 days, 576 intervals, 480 cells):

| Check | Result |
| --- | --- |
| KPI rows | 278,313 |
| Rows after duplicate removal | 272,759 (5,554 removed) |
| Duplicate (cell, time) pairs | 5,554, of which 2,197 differ in `dl_bytes_total` |
| Rows that arrive behind the newest time | 32,437, biggest lag 115 minutes |
| Cells with fewer than 576 readings | 21 (smallest 105) |
| `prb_util` empty | 1,386 |
| `prb_util` max per vendor | ALPHA 99.5, BRAVO 99.5, CHARLIE 0.995 before scaling, 99.5 after |
| Decommissioned cells | 7, and 0 readings come after `decommissioned_at` |
| Maintenance windows | 10 on 10 sites |
| Total downlink traffic | 74,753 GB |
| Cell down runs | 44 |
| Incidents | 24 — 7 planned, 17 unplanned |

3 of the 10 approved windows have no incident. This agrees with the dictionary:
approved does not mean the work happened.

The data dictionary was wrong on one line only: the `prb_util` units for
ALPHA, BRAVO and CHARLIE. It is corrected now, and the old text is kept in a
note.

## 5. Run the pipeline and the API

The pipeline reads `data/raw` and writes `data/output`:

```
python scripts/run_pipeline.py
```

On the real files it prints: 278,313 rows read, 272,759 clean, 5,554
duplicates removed, 74,753 GB of traffic, mean prb 42.085, about 5 seconds.

Start the API so it serves those JSON files:

```
python -m uvicorn noc.api.app:app --host 127.0.0.1 --port 8000 --app-dir src
```

Then open `http://127.0.0.1:8000/api/summary`, or use `curl`. The API reads
`data/output` and `data/raw` from the folder you start it in, so start it in
the project root.

Endpoints: `/api/summary`, `/api/incidents`, `/api/incidents/{id}`,
`/api/traffic`, `/api/cells`, `/api/cells/{cell_id}`, `/api/timeline`,
`/api/sleeping-cells`, `/api/evaluation`, `/api/benchmark`. Every JSON answer
contains `handover_ref: "NOC-5346"`, including the 404 answer.

`fastapi` and `uvicorn` must be installed. They are in `requirements.txt`.

## 6. Limits

- The raw CSV files are not in this worktree. The scripts were run against the
  main project folder, and the tests use small CSV files made inside each test.
- Person names, phone numbers and free-text details do not appear in this
  data, so nothing personal is stored.
- `prb_util` values are a percentage after reading. Any later step that adds
  them together gets a percentage average, not a ratio.

## 7. Commits on this branch

- `0ea4300` data classes and settings loader
- `dc00be6` streaming reader, cells and maintenance windows
- `1bf2c2a` duplicate removal and per-cell ordering
- `69bffe1` traffic, outages and planned/unplanned classification
- `7ad566b` raw-data inspector
- `0e6e4c5` dictionary comparison and prb unit checks
- `1dd95d1` CHARLIE prb_util scaled to percent
- `2dbae42` traffic and incidents check script
- `f729f2c` corrected dictionary line
