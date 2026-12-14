Submission receipt: 
DGP1.eyJ2IjoxLCJyIjoiMjMyMTUwIiwibiI6IlNpZGRoYW50IFZpamF5IFNhd2FudCIsInMiOjE3OTcyMjcyMjQ2OTksImEiOnsiYTMiOiIxNyIsImExIjoiMjcyNzU5IiwiYTIiOiI3NDc1My4wIiwiYTQiOiI0Mi4wOSIsImE1IjoiTUg0Njk1LTEsTUg0Nzk5LTEsTUg1NDgzLTMsTUg1NTU4LTEsTUg5MjM0LTEsTUg5NDUxLTMiLCJhNiI6Ijc0NzU1LjUiLCJhNyI6IjEzIn0sInQiOnsiYTEiOls4Nzc4ODg2LDg3Nzg4ODZdLCJhMiI6Wzg3ODMxNTksODc4MzE1OV0sImEzIjpbODc4NzE3Nyw4Nzg3MTc3XSwiYTQiOls4NzkyMDMzLDg3OTIwMzNdLCJhNSI6Wzg3OTY0NjMsODc5NjQ2M10sImE2IjpbODgwNzgxMiw4ODA3ODEyXSwiYTciOls4ODEzMjkxLDg4MTMyOTFdfSwiY3IiOjQwMjMxNjksImciOjg5MjgzNTd9.u56yru

# Digiplus Night-Shift NOC Handover — KPI Pipeline, API & Console

End-to-end streaming telecom KPI ingestion, deduplication, outage & sleeping-cell detection, FastAPI backend, and Next.js 15 operations console for a 480-cell / 160-site network over a 48-hour monitoring window (`2026-12-07T00:00:00Z` to `2026-12-08T23:55:00Z`).

---

## 1. Executive Summary & Evaluation Snapshot (`A1`–`A7`)

Generated from the real dataset (`data/raw/kpi_5min.csv`, `data/raw/cells.csv`, `data/raw/maintenance.csv`) and stored in `data/output/evaluation.json` (with immutable baseline snapshot `data/output/evaluation_baseline.json`):

| Check | Description | Verified Output | Source Artifact |
| --- | --- | --- | --- |
| **A1** | Clean deduplicated KPI readings (baseline) | `272759` (`272828` after `kpi_late.csv`) | `data/output/clean_summary_baseline.json` |
| **A2** | Total downlink traffic (`bytes / 1e9`, 2 dp, baseline) | `74753.0` GB (`74,753,000,898,775` bytes) | `data/output/traffic_per_cell_baseline.json` |
| **A3** | Count of `UNPLANNED` incidents (`min_consecutive_down=2`, baseline) | `17` (`24` total: `7 PLANNED`, `17 UNPLANNED`) | `data/output/incidents_baseline.json` |
| **A4** | Mean normalized PRB utilisation (%, 2 dp, baseline) | `42.09` (`42.085224...` across `271,391` non-null readings) | `data/output/prb_summary_baseline.json` |
| **A5** | Confirmed sleeping cells (comma-separated, baseline) | `MH4695-1,MH4799-1,MH5483-3,MH5558-1,MH9234-1,MH9451-3` | `data/output/sleeping_cells.json` |
| **A6** | Post-change-request total GB (`kpi_late.csv`, 2 dp) | `74755.5` GB (`74,755,500,107,908` bytes) | `data/output/evaluation.json` |
| **A7** | Post-change-request `UNPLANNED` incidents (`min_consecutive_down=3`) | `13` (`20` total: `7 PLANNED`, `13 UNPLANNED`; adds `MH9272` `12:25–13:00Z`) | `data/output/evaluation.json` |

### Baseline vs Change-Request Comparison

| Metric | Baseline (`kpi_5min.csv`, `min=2`) | Change Request (`+ kpi_late.csv`, `min=3`) |
| --- | --- | --- |
| Clean readings | `272,759` (`A1`) | `272,828` (`+69` net unique rows, `96` late rows merged per R1) |
| Total traffic (GB) | `74753.0` (`A2`) | `74755.5` (`A6`) |
| Unplanned incidents | `17` (`A3`) | `13` (`A7`; `MH9272` `2026-12-08 12:25–13:00 UTC` revealed by late rows) |
| Mean PRB (%) | `42.09` (`A4`) | `42.09` (`42.087509%` post-late) |
| Sleeping cells | `MH4695-1,MH4799-1,MH5483-3,MH5558-1,MH9234-1,MH9451-3` (`A5`) | Unchanged in `evaluation.json` baseline snapshot |

---

## 2. Problem Statement & Operational Context

Night-shift NOC teams monitor **480 cells across 160 three-sector sites** (`ALPHA`, `BRAVO`, and `CHARLIE` vendors) at 5-minute granularity across **576 intervals** (48 hours). Raw KPI streams arrive with real operational hazards:

1. **Duplicate transmissions** for the same `(cell_id, ts)` with differing counters resolved by arrival sequence (`ingest_seq`).
2. **Out-of-order arrivals** arriving up to 115 minutes late that must be reordered chronologically before delta/streak calculations.
3. **Counter resets** in cumulative `dl_bytes_total` values.
4. **Vendor unit inconsistency** on `prb_util` (`0–1` ratio vs `0–100` percentage).
5. **Time-zone mismatch** between UTC telemetry and IST maintenance schedules.
6. **Decommissioned cells** whose expected silence must never trigger outage or sleeping-cell alarms.
7. **Sleeping cells** where hardware stays available (`avail_sec > 0`) while downlink traffic and `rrc_conn` collapse compared to Day 1 baselines and active site siblings.

---

## 3. Architecture & Data Flow

```text
data/raw/{kpi_5min.csv, cells.csv, maintenance.csv}
  │
  ▼
Streaming Producer (ingest.iter_readings + load_cells + load_windows)
  │  routes by zlib.crc32(cell_id) % workers over bounded multiprocessing Queues
  ▼
N Worker Processes (dedupe per (cell_id, ts) by max ingest_seq -> build_series ->
  │  compute_traffic -> PRB sum/count -> U/D/P/M status strings -> find_cell_runs)
  ▼
Main Coordinator (merge sorted by cell_id -> align status grid -> consolidate site
  │  runs -> classify against UTC maintenance windows -> sleeping detection -> evaluation)
  ▼
data/output/*.json  ──▶  FastAPI (src/noc/api/app.py + handover_ref middleware)
                              │  /api/* JSON responses (every response & error carries handover_ref)
                              ▼
                         Next.js 15 Console (web/app/{incidents,timeline,sleeping,evaluation})
```

---

## 4. Repository Layout & Module Ownership

- `src/noc/`: Core package
  - `config.py`, `models.py`: YAML config dataclasses and domain models (`Reading`, `Cell`, `Window`, `Incident`)
  - `ingest.py`: Streaming CSV readers, UTC/IST parsing, CHARLIE `prb_util` normalization
  - `dedupe.py`, `ordering.py`: Max-`ingest_seq` deduplication and chronological per-cell sorting
  - `traffic.py`: Counter-delta traffic calculation with reset handling
  - `incidents.py`, `maintenance.py`: Down-run extraction (`CellRun`), site consolidation (`INC-0001`..), `PLANNED`/`UNPLANNED` classification
  - `sleeping.py`: Precision-calibrated Day 2 vs Day 1 + sibling sleeping-cell detector
  - `pipeline.py`, `metrics.py`, `benchmark.py`: Multiprocessing pipeline, status matrix/PRB helpers, 1 vs 4 worker benchmarker
  - `evaluation.py`, `late.py`: `A1`–`A7` evaluation builder, baseline snapshotter, late-row merge helpers
  - `api/app.py`: FastAPI application, endpoints, centralized `handover_ref` middleware, exception handlers
- `scripts/`: CLI entry points (`run_pipeline.py`, `explore_sleeping.py`, `inspect_data.py`, `inspect_pipeline.py`)
- `tests/`: Unit and end-to-end integration tests (`test_*.py`, including `test_integration.py`)
- `web/`: Next.js 15 App Router + TypeScript + Tailwind CSS console (`app/`, `components/`, `lib/`, `screenshots/`)
- `docs/CONTRACT.md`: Authoritative pipeline & schema contract
- `config.yaml`, `requirements.txt`: Runtime thresholds and Python dependencies

---

## 5. Configuration Schema (`config.yaml` & `src/noc/config.py`)

Key parameters loaded from `config.yaml`:

- `interval_minutes: 5` (300 seconds per reporting slot; 576 slots per 48 hours)
- `min_consecutive_down: 2` (baseline `>= 2` consecutive down intervals = 10 minutes to form a down run)
- `workers: 4` (default worker count for `scripts/run_pipeline.py`)
- `handover_ref: "NOC-5346"` (injected into every API JSON payload)
- `bytes_per_gb: 1000000000` (`1e9` decimal GB divisor per contract)
- `rules.baseline.min_consecutive_down: 2` / `rules.change_request.min_consecutive_down: 3`
- `sleeping_cells`:
  - `prb_util_mean_max: 3.0`
  - `dl_bytes_per_hour_max: 1000000`
  - `min_intervals: 24`
  - `max_drop_calls: 0`

---

## 6. Input Dataset & Real Data Audit (`scripts/inspect_data.py`)

Direct observations from running `python scripts/inspect_data.py --data-dir data/raw --dictionary data/raw/DATA_DICTIONARY.md`:

| Metric | Observed Real Value |
| --- | --- |
| `kpi_5min.csv` raw rows / columns | `278,313` rows, `9` columns |
| `ingest_seq` range & monotonicity | `500,961 .. 1,058,125` (`0` downward steps, `0` repeats) |
| Timestamp coverage (`ts`) | `2026-12-07T00:00:00+00:00 .. 2026-12-08T23:55:00+00:00` (`576` distinct) |
| Distinct cells in KPI vs `cells.csv` | `480` in KPI / `480` in `cells.csv` (all matching `<site>-<digits>`) |
| Duplicate `(cell_id, ts)` pairs | `5,554` extra rows (`2,197` differ in `dl_bytes_total`) |
| Clean deduplicated readings | `272,759` |
| Out-of-order arrivals | `32,437` behind global running max `ts` (max lag `115 minutes`); `30,762` behind per-cell running max `ts` |
| `prb_util` nulls | `1,386` raw rows (`1,368` after deduplication) |
| `dl_bytes_total` min / max | `0 / 426,399,366,081` |
| `rrc_conn` / `drop_calls` / `call_attempts` max | `160` / `4` / `382` |
| `avail_sec` range | `0 .. 300` (partial values observed between `120` and `290`) |
| Cells with `< 576` readings | `21` cells (minimum `105` readings on `MH9063-3`, maximum per cell `595`) |
| `maintenance.csv` rows | `10` windows across `10` sites |

---

## 7. Data Dictionary Discrepancy & Vendor PRB Normalisation

The original `data/raw/DATA_DICTIONARY.md` claimed that **BRAVO** reported `prb_util` as a `0–1` ratio while **ALPHA** and **CHARLIE** sent percentages. Inspecting the real CSV via `scripts/inspect_data.py` proved the opposite:

| Vendor | Cells | Raw Readings | Raw `prb_util` Min..Max | Share `<= 1.0` | Normalized Min..Max |
| --- | --- | --- | --- | --- | --- |
| `ALPHA` | `198` | `114,077` | `0 .. 99.5` | `0.1%` | `0 .. 99.5` |
| `BRAVO` | `171` | `98,808` | `0 .. 99.5` | `0.2%` | `0 .. 99.5` |
| `CHARLIE` | `111` | `64,042` | `0 .. 0.995` | `100.0%` | `0 .. 99.5` |

Accordingly:
- `src/noc/ingest.py` exposes `iter_readings(path, vendor_by_cell)` and multiplies `prb_util` by `100.0` (`round(value * 100.0, 6)`) at parse time whenever `vendor == "CHARLIE"`.
- Empty values remain `None` (never `0`).
- Any non-empty `prb_util` whose `cell_id` lacks a known vendor raises `ValueError` naming the file and line number.
- `data/raw/DATA_DICTIONARY.md` and `docs/CONTRACT.md` were updated to reflect this rule while preserving the historical discrepancy note.

---

## 8. Streaming Ingestion, Validation & Deterministic Partitioning

- **Strict fail-fast validation (`src/noc/ingest.py`)**: Reads `kpi_5min.csv` lazily line-by-line via `csv.DictReader`; requires timezone-aware `ts`, non-empty `cell_id`, valid headers, and rejects malformed numbers or missing columns with file path and 1-based line numbers.
- **Deterministic routing (`src/noc/pipeline.py`)**: The single reader process hashes `cell_id.encode("utf-8")` with `zlib.crc32` (never Python's randomized `hash()`) modulo `workers`, sending batches over bounded `multiprocessing.Queue` channels followed by `None` sentinels.
- **Deduplication (`src/noc/dedupe.py`)**: Each worker keeps one `Reading` per `(cell_id, ts)` with the highest integer `ingest_seq` (`5,554` duplicates dropped on the real dataset). Missing `prb_util` is preserved if it owns the highest `ingest_seq`.
- **Chronological Ordering (`src/noc/ordering.py`)**: Each cell's readings are sorted by `(ts, ingest_seq)` before computing traffic, streaks, or status strings.

---

## 9. Traffic Calculation & Gap Handling Rule

Downlink volume per interval is computed in `src/noc/traffic.py::compute_traffic()` on each cell's deduplicated, time-sorted series:

1. **First reading**: Produces `0` bytes because no prior counter exists.
2. **Normal counter growth (`current >= previous`)**: Interval traffic is `current_value - previous_value`.
3. **Counter reset (`current < previous`)**: Assumes counter wrap/reset and emits `max(current_value, 0)` so traffic is never negative.
4. **Gap handling rule (`docs/CONTRACT.md`)**: Because intervals may be missing (`M`), `previous` refers to the **previous AVAILABLE reading of the same cell** rather than only `t - 5m`. Since `dl_bytes_total` is cumulative, computing `current - previous_available` preserves the full byte volume across missing telemetry slots without fabrication or negative spikes.

Across all 480 cells on the real dataset: **total traffic = `74,753,000,898,775` bytes = `74753.00` GB** (`A2 = 74753.0`).

---

## 10. PRB Utilisation Aggregation

`src/noc/metrics.py` accumulates `(sum, count, missing_count)` per cell using vendor-normalized `prb_util` values, strictly ignoring `None` so missing telemetry never drags down mean utilisation:

- Clean PRB sum: `11,421,551.14` (`11421551.139999997`)
- Valid (non-null) clean PRB count: `271,391`
- Clean missing PRB readings: `1,368` (`271,391 + 1,368 = 272,759` clean readings)
- Mean PRB: `42.085224...%` -> **`A4 = 42.09`** (vs unnormalized pre-fix mean `~32.48%`).

---

## 11. Availability Status Matrix (`U`/`D`/`P`/`M`) & Decommissioned Cells

`src/noc/metrics.py::build_status_string()` maps every cell onto the **576-interval** UTC grid (`2026-12-07T00:00:00Z` + `5m * i`):

- `U`: `avail_sec >= 300` (fully up)
- `D`: `avail_sec <= 0` (down)
- `P`: `0 < avail_sec < 300` (partial availability)
- `M`: Missing reading in that 5-minute slot (**never treated as `D`**)

**Decommissioned cells (`7` total in `cells.csv`)**: All `7` decommissioned cells (`MH8647-3`, `MH9063-3`, `MH2969-2`, `MH7698-1`, `MH1874-1`, `MH8845-3`, `MH2399-2`) emit `0` readings after their `decommissioned_at` timestamp (verified by `inspect_data.py`). Their trailing `M` intervals are labeled *"decommissioned (expected silence)"* in the console and excluded from sleeping-cell detection.

---

## 12. Outage Runs & Incident Consolidation (Exclusive `end`)

1. `src/noc/incidents.py::find_cell_runs()` detects contiguous intervals with `avail_sec == 0` spaced **exactly 5 minutes apart** (`M` gaps and `avail_sec > 0` break streaks). Streaks with length `>= min_consecutive_down` (`2` baseline = `>= 10 min`) yield **`44` cell down runs**.
2. **Exclusive `end` convention**: A run starting at `t_0` with final down interval starting at `t_last` records `end = t_last + 5 minutes` (exclusive). Thus `duration_min == (end - start) / 60s`, and two adjacent windows `[01:00, 01:15)` and `[01:15, 01:30)` touch without overlapping (`a.start < b.end and b.start < a.end` is false).
3. `consolidate()` merges strictly overlapping cell runs on the same site into site-level incidents numbered deterministically (`INC-0001`..`INC-0024`), producing **`24` incidents** total.

---

## 13. Maintenance Window Time-Zone Conversion (`IST -> UTC`) & Classification

`maintenance.csv` provides naive timestamps in India Standard Time (`Asia/Kolkata`, UTC+05:30). `src/noc/ingest.py::load_windows()` attaches `ZoneInfo("Asia/Kolkata")` and converts every timestamp to UTC (requiring `tzdata` on Windows). For example:

- `2026-12-08 01:30 IST` -> `2026-12-07T20:00:00+00:00` (earliest window start in `maintenance.csv`)
- `2026-12-08 02:00 IST` -> `2026-12-07T20:30:00+00:00`

Across the **10 approved windows** (`10` sites, UTC start `2026-12-07T20:00Z .. 2026-12-08T20:30Z`), `src/noc/maintenance.py::classify()` marks an incident `PLANNED` **only** when one maintenance window of that site fully encloses it (`window.start <= incident.start and incident.end <= window.end`). Partial overlaps are `UNPLANNED`.

- Observed classification: **`7 PLANNED`**, **`17 UNPLANNED`** (`A3 = 17`).
- `3` of the `10` approved windows have no outage (`CHG` approved != work executed).

---

## 14. Sleeping-Cell Detection & Confidence Scoring

Because false positives carry high operational cost, `src/noc/sleeping.py` isolates Day 2 (`2026-12-08 UTC`) sleeping anomalies using four corroborating signals (also explored via `scripts/explore_sleeping.py`):

1. Contiguous Day 2 run of `>= 24` available intervals (`avail_sec > 0`) with near-zero traffic (`<= 1,000,000` bytes/hour threshold via `config.yaml`) and `rrc_conn <= 1` (`mean <= 0.5`).
2. Same Day 1 (`2026-12-07 UTC`) time-of-day slots were genuinely busy (`>= 100 MB/h` and mean `rrc_conn >= 5.0`), filtering out naturally quiet rural cells.
3. Excluded if decommissioned, inside an active IST-to-UTC maintenance window, or overlapping a `DOWN` incident.
4. At least one active sibling sector on the same site stayed busy (`>= 100 MB/h` and mean `rrc_conn >= 5.0`) during those exact slots.

Result on the real dataset: **`6` confirmed high-confidence sleeping cells (`A5`)**:
`MH4695-1`, `MH4799-1`, `MH5483-3`, `MH5558-1`, `MH9234-1`, `MH9451-3`. Any sub-threshold Day 2 quiet runs are separated into `near_misses` rather than polluting `A5`.

---

## 15. Evaluation, State Persistence & Incremental Change Request (`evaluation.py`, `pipeline.py`)

### Persisted State & Incremental `--late` Processing
After the baseline run, `src/noc/pipeline.py` persists immutable baseline snapshots (`*_baseline.json`) and incremental state under `data/output/state/` (`clean_series.json` via `late.write_clean_series`, `traffic_by_cell.json`, `down_runs.json`, `prb_by_cell.json`, `status_by_cell.json`, `incidents_by_site.json`, and `meta.json`).

Running `python -m noc.pipeline --late data/raw/kpi_late.csv`:
1. Streams `kpi_late.csv` (`96` rows, >2 hours late, including `CHARLIE` ratios scaled x100) through `ingest.iter_readings` and calls `late.merge_late_rows` (`R1`: higher `ingest_seq` wins per `(cell_id, ts)`).
2. Identifies **`33` dirty cells** (and **`21` affected sites**), updating clean readings from `272,759` to **`272,828`** (`278,409` total raw rows read, `5,581` duplicates removed).
3. Recomputes traffic, PRB stats, `U/D/P/M` status strings, and `find_cell_runs` (with `rules.change_request.min_consecutive_down = 3`) **only for dirty cells**, reusing persisted `down_runs.json` entries (filtered to `n_intervals >= 3`) for clean cells.
4. Consolidates and classifies incidents **only for affected sites**, revealing unplanned outage `INC-0013` on **`MH9272`** (`2026-12-08T12:25:00Z` to `2026-12-08T13:00:00Z`, `35` min across `MH9272-1`, `MH9272-2`, `MH9272-3`) only after late rows fill the gap, while dropping 2-interval runs under the stricter `min_consecutive_down=3` rule (`20` total incidents: `7 PLANNED`, `13 UNPLANNED`).

### Baseline Snapshot & Side-by-Side Evaluation
`src/noc/evaluation.py::build_evaluation()` keeps **`A1..A5`** locked to `data/output/evaluation_baseline.json` (`A1=272759`, `A2=74753.0`, `A3=17`, `A4=42.09`, `A5="MH4695-1,MH4799-1,MH5483-3,MH5558-1,MH9234-1,MH9451-3"`) while computing post-change-request **`A6 = 74755.5`** and **`A7 = 13`**. Running `python -m noc.evaluation` prints `evaluation.json` together with a side-by-side `Baseline` vs `Change Request` comparison table (`format_comparison`).

---

## 16. Multiprocessing Benchmark (`benchmark.py`)

Measured on Windows 11 (`Windows-11-10.0.26300-SP0`), Python `3.12.5`, `16` logical CPUs across the full `278,313`-row baseline dataset (`data/output/benchmark.json`) and incremental `96`-row `kpi_late.csv` run (`data/output/benchmark_late.json`):

| Run | Workers | Rows | Elapsed Seconds | Throughput (`rows_per_sec`) | Output Parity vs 1-Worker |
| --- | --- | --- | --- | --- | --- |
| Baseline (`kpi_5min.csv`) | `1` | `278,313` | `3.066` | `90,773.98` | Baseline |
| Baseline (`kpi_5min.csv`) | `4` | `278,313` | `3.146653` | `88,447.31` | Identical (`traffic_per_cell`, `prb_summary`, `status_matrix`, `incidents`, `clean_readings`) |
| Incremental (`--late kpi_late.csv`) | `1` | `96` | `3.297924` | `29.11` | Baseline late |
| Incremental (`--late kpi_late.csv`) | `4` | `96` | `3.77546` | `25.43` | Identical to 1-worker and full recompute from both files |

*Engineering note*: On Windows (`spawn` multiprocessing start method), spawning 4 worker processes and pickling batches/state dominates runtime for a ~3s dataset, while deterministic `zlib.crc32` routing + `sorted(cell_id)` merging guarantees bit-identical outputs regardless of worker count.

---

## 17. Output Artifacts Specification (`data/output/`)

Running the pipeline and incremental `--late` step populates `data/output/` with:

- `clean_summary.json` (+ `clean_summary_baseline.json`): `rows_read`, `clean_readings`, `duplicates_removed`, `late_rows`, `dedupe_seconds`, `total_seconds`, `missing_prb_readings`, `workers`
- `traffic_per_cell.json` (+ `traffic_per_cell_baseline.json`): Map of `cell_id -> total_dl_bytes` (`480` entries)
- `prb_summary.json` (+ `prb_summary_baseline.json`): `sum`, `count`, `mean`
- `status_matrix.json` (+ `status_matrix_baseline.json`): Map of `cell_id -> 576-char U/D/P/M string`
- `incidents.json` (+ `incidents_baseline.json`): Consolidated sorted incident records (`24` baseline / `20` post-CR) with per-cell evidence
- `sleeping_cells.json` (+ `sleeping_cells_baseline.json`): Confirmed sleeping-cell diagnostics (`6` baseline cells)
- `evaluation.json` & `evaluation_baseline.json`: `A1..A7` evaluation (`A6=74755.5`, `A7=13`) and immutable `A1..A5` baseline snapshot
- `benchmark.json` & `benchmark_late.json`: `1` vs `4` worker timing and environment metadata
- `state/`: Persisted incremental state (`clean_series.json`, `traffic_by_cell.json`, `down_runs.json`, `prb_by_cell.json`, `status_by_cell.json`, `incidents_by_site.json`, `meta.json`)

---

## 18. Backend REST API & `handover_ref` Middleware (`src/noc/api/app.py`)

FastAPI serves pipeline outputs from `data/output/` and cell metadata from `data/raw/cells.csv`:

- `GET /api/summary` — Clean summary, PRB summary, total traffic GB, incident & sleeping counts
- `GET /api/incidents` & `GET /api/incidents/{incident_id}` — All incidents or one incident (`{"incidents": [...]}` wrapper)
- `GET /api/traffic` — Total bytes/GB and `per_cell` map
- `GET /api/cells` & `GET /api/cells/{cell_id}` — Inventory enriched with status, vendor, traffic, and down/missing counts
- `GET /api/timeline` — Grid start/interval/counts plus `status_matrix`
- `GET /api/sleeping-cells` — Confirmed sleeping cells (`{"sleeping_cells": [...]}`)
- `GET /api/evaluation` & `GET /api/benchmark` — Evaluation report (`A1..A7`) and `1` vs `4` worker benchmark records

**Central `handover_ref` enforcement**: A single HTTP middleware (`handover_ref_middleware`) plus exception handlers (`StarletteHTTPException`, `RequestValidationError`, and `Exception`) inject `"handover_ref": "NOC-5346"` at the top level of **every** JSON response—including `404` (`GET /api/incidents/missing`), `422` validation errors, unhandled `500` errors, and post-change-request `/api/evaluation` payloads (where `A6=74755.5`, `A7=13`, and `"baseline"` preserves `A1..A5`). Collection responses are wrapped in named objects (e.g., `{"incidents": [...]}`) so the top-level key can always be attached.

---

## 19. Web Dashboard & Visual Analytics (`web/`)

Built with **Next.js 15**, **App Router**, **TypeScript**, and **Tailwind CSS** (zero external chart or UI component libraries; visualisations use native `<canvas>` and pure `<svg>`):

- **Header & Context**: Tab navigation (`/incidents`, `/timeline`, `/sleeping`, `/evaluation`), URL-synced filters (no `localStorage` dependency), global **IST / UTC** time-zone toggle (default `IST`), and footer displaying live `handover_ref: NOC-5346` status (raising a red warning badge if omitted by any response).
- **`/incidents`**: KPI summary strip + incident breakdown visualisations (`Charts.tsx`) + filterable table with expandable per-cell `down_intervals` and `avail_sec` evidence.
- **`/timeline`**: High-speed custom `<canvas>` heatmap (`480` cells x `576` intervals) scaled by `devicePixelRatio` with sticky headers, run-length `fillRect` rendering, hover tooltip, pinned side inspection panel (linking incidents and site siblings), decommissioned markers, and toggleable incident/maintenance overlays.
- **`/sleeping`**: Side-by-side Day 1 vs Day 2 GB bars, availability %, time ranges, expandable telemetry evidence, and collapsed `near_misses` guard section (if returned).
- **`/evaluation`**: `A1..A7` cards (`PENDING` badge styling on `A6`/`A7`), baseline vs change-request comparison pairs (`A2` vs `A6`, `A3` vs `A7`), `A5` chips, and `1 vs 4` worker benchmark charts & metrics.

---

## 20. Testing & Verification Suite (`tests/`)

All `58` unit and end-to-end integration tests pass on Python 3.12 (`pytest tests/ -v`):

- Unit suites: `test_ingest.py`, `test_dedupe.py`, `test_ordering.py`, `test_traffic.py`, `test_incidents.py`, `test_maintenance.py`, `test_late.py`, `test_pipeline.py` (including incremental `--late` vs full recompute from combined CSVs, `1` vs `4` worker late parity, real-data `A6`/`A7` + `MH9272` verification), `test_sleeping.py`, `test_evaluation.py` (baseline snapshot preservation alongside `A6`/`A7` and `format_comparison`), `test_api.py` (iterates every FastAPI route + `404` + `422` + `500` checking `handover_ref`).
- End-to-end integration suite (`tests/test_integration.py`): Runs 1-worker and 4-worker pipelines directly on `data/raw/`, verifies byte/JSON parity across all deterministic artifacts, verifies `sleeping_cells` and `evaluation` (`A1..A5`), and verifies FastAPI responses against real outputs.

---

## 21. Setup, Commands & Verification Runbook

### Prerequisites
- Python `>= 3.11` (verified on Python `3.12.5`)
- Node.js `>= 20` & `npm` (for `web/`)
- Raw data files placed in `data/raw/`: `kpi_5min.csv`, `kpi_late.csv`, `cells.csv`, `maintenance.csv`

### 1) Create Virtual Environment & Install Backend Dependencies

On **Windows (PowerShell)**:
```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

On **Linux / macOS**:
```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

### 2) Run Full Streaming Pipeline, Change-Request Late Merge, Benchmark & Evaluation

```powershell
# 1. Baseline 4-worker pipeline, benchmark, sleeping detection, and A1..A5 snapshot + persisted state:
.venv\Scripts\python.exe scripts/run_pipeline.py --workers 4 --benchmark

# 2. Apply incremental Change Request (kpi_late.csv + min_consecutive_down=3) and compute A6/A7:
$env:PYTHONPATH = "src"
.venv\Scripts\python.exe -m noc.pipeline --late data/raw/kpi_late.csv --workers 4
.venv\Scripts\python.exe -m noc.evaluation
.venv\Scripts\python.exe -m noc.benchmark --late data/raw/kpi_late.csv

# Optional data inspection scripts:
.venv\Scripts\python.exe scripts/inspect_data.py --data-dir data/raw --dictionary data/raw/DATA_DICTIONARY.md
.venv\Scripts\python.exe scripts/inspect_pipeline.py --data-dir data/raw
.venv\Scripts\python.exe scripts/explore_sleeping.py
```

### 3) Run Tests

```powershell
.venv\Scripts\python.exe -m pytest tests/ -v
```

### 4) Start Backend API & Web UI

Terminal 1 — FastAPI Backend (`http://127.0.0.1:8000`):
```powershell
.venv\Scripts\python.exe -m uvicorn noc.api.app:app --host 127.0.0.1 --port 8000 --app-dir src
```

Terminal 2 — Next.js 15 Frontend (`http://localhost:3000`, proxying `/api/*` to `:8000`):
```powershell
cd web
npm install
npm run build
npm run dev
```

---

## 22. Known Limitations, Design Trade-offs & Features Cut / Deferred

- **No Geographic Map**: Excluded because `data/raw/cells.csv` has zero latitude/longitude coordinates; fabricating site coordinates is prohibited by spec.
- **Sleeping-Cell Re-scoring on `--late`**: `A5` and `sleeping_cells.json` intentionally remain locked to the validated Day 1 / Day 2 baseline detection (`MH4695-1`, `MH4799-1`, `MH5483-3`, `MH5558-1`, `MH9234-1`, `MH9451-3`); the `33` dirty cells in `kpi_late.csv` fill reporting gaps and uncover outage `MH9272`.
- **Standalone Maintenance Endpoint Not Exposed**: Maintenance classification is surfaced through incident `classification`/`ticket` fields; there is no dedicated `/api/maintenance` endpoint (`data/raw/maintenance.csv` windows are therefore not directly listed via REST).
- **Near-Misses List**: `src/noc/sleeping.py` and `scripts/explore_sleeping.py` separate sub-threshold `near_misses` cleanly in memory/stdout, but `data/output/sleeping_cells.json` and `GET /api/sleeping-cells` emit only the confirmed `A5` sleeping cells to prevent false positives in downstream evaluation.
- **Next.js Proxy Mode**: The Next.js UI proxies `/api/:path*` via `web/next.config.ts` to `:8000` (overridable via `NEXT_PUBLIC_API_BASE` in `web/.env.local`), requiring the Node.js Next server rather than a standalone static-HTML export.
