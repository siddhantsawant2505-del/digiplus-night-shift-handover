# Antigravity Documentation

This document explains, in simple language and in detail, every task performed by **Antigravity** on the **Digiplus Night-Shift NOC Handover** project (`antigravity/rules` branch).

While **Freebuff** wrote the core data ingestion, deduplication, ordering, traffic calculation, down-run extraction, and planned-maintenance matching modules (`models.py`, `config.py`, `ingest.py`, `dedupe.py`, `ordering.py`, `traffic.py`, `incidents.py`, `maintenance.py`, `late.py`), **Antigravity** built the parallel processing pipeline, sleeping-cell detector, evaluation engine, FastAPI web server, interactive Next.js 15 NOC console with live charts, end-to-end integration tests, full `README.md`, and verified everything on the real dataset and in a fresh clone.

---

## Overview of Tasks Completed by Antigravity

| # | Task | Key Files Created / Updated | Main Result |
| --- | --- | --- | --- |
| 1 | Streaming Multiprocessing Pipeline, Metrics, CLI & Benchmark | `src/noc/pipeline.py`, `src/noc/metrics.py`, `src/noc/benchmark.py`, `scripts/run_pipeline.py`, `tests/test_pipeline.py` | Clean `272,759` rows out of `278,313`; identical `1` vs `4` worker results |
| 2 | Sleeping-Cell Exploration & Precision Detector | `scripts/explore_sleeping.py`, `src/noc/sleeping.py`, `tests/test_sleeping.py`, `config.yaml` (`sleeping_cells`) | Found all `6` planted Day 2 sleeping cells (`A5`) with zero false positives |
| 3 | Vendor PRB Unit Alignment (`CHARLIE` x100 Fix Integration) | `src/noc/pipeline.py`, `src/noc/sleeping.py`, `scripts/explore_sleeping.py`, `docs/CONTRACT.md`, `tests/test_pipeline.py` | Mean PRB corrected from `~32.48%` to `42.09%` (`42.085224%`) |
| 4 | Evaluation Snapshot (`A1..A7`) & FastAPI REST API + `handover_ref` Middleware | `src/noc/evaluation.py`, `src/noc/api/__init__.py`, `src/noc/api/app.py`, `tests/test_evaluation.py`, `tests/test_api.py` | Every JSON endpoint and error (`404`/`422`/`500`) carries `handover_ref: "NOC-5346"` |
| 5 | Next.js 15 Operations Console, `<canvas>` Heatmap, SVG Charts & Browser QA | `web/*` (`app/`, `components/`, `lib/`, `screenshots/`) | 4 tabs (`/incidents`, `/timeline`, `/sleeping`, `/evaluation`) verified live in browser |
| 6 | Branch Merge, Integration Tests, 22-Section `README.md` & Fresh-Clone Dry Run | `README.md`, `tests/test_integration.py`, `requirements.txt`, `scripts/run_pipeline.py` | Clean merge (`46a4b7b`), `55 passed` in `pytest`, fresh-clone dry run passed |

---

## Task 1: Streaming Multiprocessing Pipeline, Metrics, CLI & Benchmark (`fb0c85b`)

### What the problem was
The raw telemetry file (`data/raw/kpi_5min.csv`) contains **278,313** rows across **480** cells over 48 hours (`576` five-minute intervals). Processing had to run quickly across multiple CPU cores without loading the whole file unnecessarily, and running with `1` worker or `4` workers had to give the **exact same answer** down to every byte and character.

### How Antigravity built it
1. **Single producer + deterministic `zlib.crc32` routing (`src/noc/pipeline.py`)**:
   - One producer reads `ingest.iter_readings(...)` line by line and assigns each row to one of `N` worker processes using `zlib.crc32(cell_id.encode("utf-8")) % workers`.
   - Because Python's built-in `hash()` changes unpredictably on every process start (`PYTHONHASHSEED`), `zlib.crc32` guarantees the exact same `cell_id` always reaches the same worker.
   - Rows move through bounded `multiprocessing.Queue` batches so memory stays controlled, followed by `None` end-of-stream sentinels so workers shut down cleanly.
2. **Per-worker processing**:
   - Each worker deduplicates `(cell_id, ts)` pairs by keeping only the row with the highest `ingest_seq` (removing `5,554` duplicates).
   - It records `dedupe_done_ts` right after deduplication finishes so `dedupe_seconds` can be timed cleanly.
   - For each cell owned by that worker, it sorts the readings chronologically, computes downlink traffic (`traffic.compute_traffic`), sums valid `prb_util` values while skipping `None` (`1,368` clean nulls), builds the 576-character status string (`U`/`D`/`P`/`M`), and extracts down streaks (`incidents.find_cell_runs`).
3. **Deterministic merge & output files (`src/noc/metrics.py`)**:
   - The main process merges all worker partials sorted strictly by `cell_id`, aligns every status string to the global grid start, merges site down-runs into incidents (`INC-0001`..`INC-0024`), classifies incidents as `PLANNED` or `UNPLANNED` against UTC maintenance windows, and writes the contract JSON files under `data/output/`.
4. **Benchmark & CLI (`src/noc/benchmark.py`, `scripts/run_pipeline.py`)**:
   - Built `python scripts/run_pipeline.py --workers 4` and `--benchmark` (plus `python -m noc.benchmark`) to time `1` vs `4` workers on real data and save `rows`, `seconds`, `rows_per_sec`, `cpu_count`, `python_version`, and `os` into `data/output/benchmark.json`.
   - Measured real Windows 11 results (Python `3.12.5`, `16` logical CPUs):
     - `1` worker: `278,313` rows in `3.066s` (`90,773.98` rows/sec)
     - `4` workers: `278,313` rows in `3.146653s` (`88,447.31` rows/sec) — slightly slower on Windows (`spawn` start method + queue pickling overhead on a ~3s workload), with bit-for-bit identical deterministic outputs.

---

## Task 2: Sleeping-Cell Exploration & Precision Detector (`e18a11e`)

### What the problem was
A "sleeping cell" is a tricky failure: the cell does not go down (`avail_sec > 0`, so standard outage rules miss it), yet almost nobody can pass traffic or stay connected on Day 2 (`2026-12-08 UTC`). However, flagging every quiet interval would create false alarms on rural night-time cells, maintenance windows, or decommissioned cells. **Precision mattered more than recall** because wrong cell IDs carry a penalty.

### How Antigravity built it
1. **Data Exploration First (`scripts/explore_sleeping.py`)**:
   - Before writing detector logic, Antigravity built an exploratory script comparing Day 1 (`2026-12-07 UTC`) vs Day 2 (`2026-12-08 UTC`) hourly traffic, consecutive zero/near-zero runs on Day 2, maintenance overlaps, `DOWN` incident overlaps, decommissioned silence, and site-sibling traffic.
2. **Four-Signal Detector (`src/noc/sleeping.py`) & Thresholds (`config.yaml`)**:
   - **`config.yaml` (`sleeping_cells`)**: Sets `prb_util_mean_max: 3.0`, `dl_bytes_per_hour_max: 1000000`, `min_intervals: 24` (2+ hours), and `max_drop_calls: 0`.
   - **Signal (a) Day 2 collapse while available**: Finds contiguous Day 2 runs of at least `24` intervals where `avail_sec > 0`, downlink traffic stays `<= 1,000,000` bytes/hour, PRB mean `<= 3.0%`, `rrc_conn <= 1` (`mean <= 0.5`), and `drop_calls <= 0`.
   - **Signal (b) Day 1 busy baseline**: Checks the exact same time-of-day slots on Day 1 and requires at least `100 MB/hour` (`100,000,000` bytes/h) and mean `rrc_conn >= 5.0` so naturally quiet cells are ignored.
   - **Signal (c) Clean exclusions**: Excludes all `7` decommissioned cells (`status != "active"` or `decommissioned_at` present), skips IST-to-UTC maintenance windows, and rejects runs overlapping a `DOWN` incident.
   - **Signal (d) Active site siblings**: Checks the other cells on the same site (each site has 3 sectors) during the exact same Day 2 slots and requires at least one non-decommissioned sibling to remain active (`>= 100 MB/h` and mean `rrc_conn >= 5.0`), proving the site itself was fine while that single sector fell asleep.
3. **Output & Near Misses**:
   - Returns each confirmed cell with `cell_id`, `site_id`, `availability_pct`, `day1_traffic_bytes`/`gb` vs `day2_traffic_bytes`/`gb`, `time_range`, confidence score, and a plain-English `reason` explaining why it was flagged.
   - Sub-threshold candidates are placed in a separate `near_misses` list so operators can inspect them without contaminating `data/output/sleeping_cells.json`.
   - Verified `6` confirmed sleeping cells: **`MH4695-1`**, **`MH4799-1`**, **`MH5483-3`**, **`MH5558-1`**, **`MH9234-1`**, **`MH9451-3`**.

---

## Task 3: Vendor PRB Unit Alignment (`CHARLIE` x100 Fix Integration)

### What happened
While checking the raw KPI distributions, the data dictionary was found to be backwards: it claimed `BRAVO` reported `prb_util` as a `0–1` ratio, when in reality **CHARLIE** (`111` cells, `64,042` rows) reported `0..0.995` while **ALPHA** (`198` cells, max `99.5`) and **BRAVO** (`171` cells, max `99.5`) already sent percentages. Without normalizing CHARLIE (`* 100`), the average PRB appeared artificially low (`~32.48%`).

### What Antigravity updated
- Aligned callers (`src/noc/pipeline.py`, `src/noc/sleeping.py`, `scripts/explore_sleeping.py`) and updated `docs/CONTRACT.md` to support `iter_readings(path, vendor_by_cell)` so CHARLIE PRB ratios are multiplied by `100.0` at ingest time while empty strings remain `None`.
- Added unit tests in `tests/test_pipeline.py` verifying CHARLIE `0.5 -> 50.0`, ALPHA `0.5 -> 0.5`, and empty `-> None`.
- Re-verified the real dataset numbers:
  - `clean_readings`: **`272,759`**
  - `total_traffic_gb`: **`74,753.00`** GB (`74,753,000,898,775` bytes)
  - `mean_prb`: **`42.09%`** (`42.085224...%` across `271,391` non-null readings)

---

## Task 4: Evaluation Engine (`A1..A7`) & FastAPI Server (`9f39916`)

### Evaluation Snapshot (`src/noc/evaluation.py`, `tests/test_evaluation.py`)
- Reads directly from pipeline JSON outputs in `data/output/` (never re-computing business logic from raw CSVs) and builds `data/output/evaluation.json`:
  - **`A1`**: `272759` (`clean_readings`)
  - **`A2`**: `74753.0` (`total_traffic_bytes / 1e9`, rounded to 2 decimals)
  - **`A3`**: `17` (count of `UNPLANNED` incidents)
  - **`A4`**: `42.09` (`prb_summary["mean"]`, rounded to 2 decimals)
  - **`A5`**: `"MH4695-1,MH4799-1,MH5483-3,MH5558-1,MH9234-1,MH9451-3"` (comma-separated sleeping cell IDs)
  - **`A6` & `A7`**: `"PENDING"` (awaiting the late-row change request)
- Automatically writes `data/output/evaluation_baseline.json` preserving the initial `A1..A5` numbers without overwriting it on subsequent runs unless `overwrite_baseline=True`.

### FastAPI Backend & Central `handover_ref` Middleware (`src/noc/api/app.py`, `tests/test_api.py`)
- Implemented REST endpoints serving the NOC outputs and cell inventory:
  - `/api/summary`, `/api/incidents`, `/api/incidents/{incident_id}`, `/api/traffic`, `/api/cells`, `/api/cells/{cell_id}`, `/api/timeline`, `/api/sleeping-cells`, `/api/evaluation`, `/api/benchmark`.
- **Single-point enforcement**: Added `handover_ref_middleware` plus exception handlers (`StarletteHTTPException`, `RequestValidationError`, and `Exception`) so **every** JSON response—including `404`, `422` validation errors, and `500` server errors—contains `"handover_ref": "NOC-5346"` at the top level. Collection endpoints return objects like `{"incidents": [...]}` so the top-level field always fits cleanly.
- Verified in `tests/test_api.py` by iterating across every API route in `app.routes`, plus testing `404`, `422`, and unhandled `500` responses.

---

## Task 5: Next.js 15 NOC Console, Custom `<canvas>` Heatmap & SVG Graphs (`e0137d3`..`8fecb1f`)

### Frontend Architecture (`web/`)
Built a clean, zero-external-UI-library Next.js 15 App Router + TypeScript + Tailwind CSS web console inside `web/`, proxying `/api/:path*` to FastAPI (`http://localhost:8000/api/:path*`, overridable via `NEXT_PUBLIC_API_BASE` in `web/.env.local`):
- **Shared Core & Layout (`web/lib/`, `web/components/`)**:
  - `web/lib/api.ts` & `web/lib/types.ts`: One typed `fetch` wrapper (`cache: "no-store"`) throwing clear errors on non-2xx responses.
  - `web/lib/tz.tsx` & `web/lib/time.ts`: Global **IST / UTC** time-zone toggle (defaulting to `IST = UTC+5:30`) used consistently across every page and tooltip.
  - `web/components/ConsoleShell.tsx`: Navigation header (`/incidents`, `/timeline`, `/sleeping`, `/evaluation`) and live footer checking `"handover_ref": "NOC-5346"` from API responses (showing a red alert badge if it is ever missing).
  - Shared UI primitives (`Badge.tsx`, `DataState.tsx` for loading/error/empty states, `Table.tsx`).
- **Four Operational Views (`web/app/`)**:
  1. **`/incidents` ([page.tsx](file:///c:/Users/Siddhant%20Sawant/OneDrive/Desktop/New%20folder/digiplus-night-shift-handover/web/app/incidents/page.tsx))**: KPI summary cards (`total`, `unplanned`, `planned`, `mean PRB / traffic`, `sleeping cells`), URL-synced classification & site search filters, clickable `PLANNED`/`UNPLANNED` badges and tickets, and expandable evidence rows showing exact down timestamps and `avail_sec` per cell.
  2. **`/timeline` ([page.tsx](file:///c:/Users/Siddhant%20Sawant/OneDrive/Desktop/New%20folder/digiplus-night-shift-handover/web/app/timeline/page.tsx), [Heatmap.tsx](file:///c:/Users/Siddhant%20Sawant/OneDrive/Desktop/New%20folder/digiplus-night-shift-handover/web/components/Heatmap.tsx))**:
     - Custom `<canvas>` heatmap sized with `devicePixelRatio` showing **480 cells** grouped by site x **576 intervals** (`U` green, `D` red, `M` grey, `P` amber).
     - Uses run-length `fillRect` batching instead of per-pixel draws so panning and filtering stay instant; sticky time axis on top (with Day 2 UTC boundary marker) and sticky site/cell column on the left.
     - Simple mouse coordinate hover tooltip showing state letter (`U/D/M/P` for colour-blind accessibility), vendor, band, and localized timestamp; clicking a cell pins a side inspection drawer linking its incidents, sibling sectors, and *"decommissioned (expected silence)"* markers.
     - Toggleable incident span outlines and converted IST->UTC maintenance window bands, plus site, vendor, and status filters (`all`, `has down`, `has missing`, `decommissioned`, `sleeping suspect`).
  3. **`/sleeping` ([page.tsx](file:///c:/Users/Siddhant%20Sawant/OneDrive/Desktop/New%20folder/digiplus-night-shift-handover/web/app/sleeping/page.tsx))**: Table of confirmed Day 2 sleeping cells with availability %, Day 1 vs Day 2 GB bars, time windows, plain-English explanations, expandable evidence, and a collapsed near-misses guard section (if returned by the API).
  4. **`/evaluation` ([page.tsx](file:///c:/Users/Siddhant%20Sawant/OneDrive/Desktop/New%20folder/digiplus-night-shift-handover/web/app/evaluation/page.tsx))**: `A1..A7` evaluation cards (`PENDING` badges on `A6`/`A7`), side-by-side baseline vs change-request comparisons (`A2` vs `A6`, `A3` vs `A7`), clickable `A5` sleeping-cell chips, and the `1 vs 4` worker benchmark comparison panel.
- **Dashboard Design Review & Custom SVG Charts (`8fecb1f`, `web/components/Charts.tsx`)**:
  - Built three pure-SVG interactive visualisations with zero third-party chart packages:
    - `StackedColumnChart`: 48-hour Unplanned vs Planned incident histogram with Day 2 boundary marker on `/incidents`.
    - `HorizontalRankedChart`: Interactive top outage sites chart on `/incidents` (clicking a bar filters the table), Day 1 vs Day 2 traffic drop comparison on `/sleeping`, and 1 vs 4 worker throughput/runtime bars on `/evaluation`.
    - `NetworkTrendChart`: 576-interval dual-series concurrent down (`D`) vs missing (`M`) cell trend curve on `/timeline`.
  - Verified live in headless browser across all 4 routes (`npm run lint` -> zero errors, `npm run build` -> `8/8` pages) and saved screenshots under `web/screenshots/{incidents,timeline,sleeping,evaluation}.png`.

---

## Task 6: Branch Merge, End-to-End Integration Tests, `README.md` & Fresh-Clone Dry Run (`46a4b7b`, `4e36848`)

1. **Clean Branch Merge (`46a4b7b`)**: Merged `freebuff/build-noc-kpi-ingest-pipeline` (`2bfe01a`) into `antigravity/rules`, resolving `config.yaml` (preserving both `rules.baseline`/`rules.change_request` and `sleeping_cells` thresholds) and `docs/CONTRACT.md`.
2. **Dependency & Runner Reproducibility (`requirements.txt`, `scripts/run_pipeline.py`)**:
   - Added `tzdata` (required for `ZoneInfo("Asia/Kolkata")` on Windows) and `httpx` (required for FastAPI `TestClient`) to `requirements.txt`.
   - Updated `scripts/run_pipeline.py` so a single CLI invocation runs the streaming pipeline, optional `--benchmark`, Day 2 sleeping-cell detection (`run_sleeping_detection`), and `A1..A7` evaluation (`build_evaluation`), ensuring `data/output/` always stays consistent across CLI, API, and UI.
3. **End-to-End Integration Test Suite (`tests/test_integration.py`)**:
   - Runs both `1`-worker and `4`-worker pipelines on the real `data/raw/` CSVs, asserts identical deterministic JSON outputs, verifies `A1..A5` match pipeline metrics (`272759`, `74753.0`, `17`, `42.09`, and the 6 sleeping cells), and verifies FastAPI routes return `200` with `"handover_ref": "NOC-5346"`.
   - Ran full test suite: **`55 passed, 1 warning in 17.64s`**.
4. **Comprehensive `README.md` (22 Sections) & Fresh-Clone Dry Run**:
   - Authored [README.md](file:///c:/Users/Siddhant%20Sawant/OneDrive/Desktop/New%20folder/digiplus-night-shift-handover/README.md) with `Submission receipt: <PENDING - to be provided>` on line 1, documenting all 22 project sections including IST->UTC conversion, decommissioned silence, the data dictionary unit discrepancy, central `handover_ref` middleware, the traffic gap rule (`previous AVAILABLE reading`), exclusive incident `end`, and cut/deferred features.
   - Executed an end-to-end fresh-clone dry run in a clean directory (`git clone` -> new `.venv` -> `pip install -r requirements.txt` -> copy raw CSVs -> `scripts/run_pipeline.py --workers 4 --benchmark` -> `pytest tests/ -v` (`55 passed`) -> `cd web && npm install && npm run build` (`8/8` static pages) -> live `uvicorn` `/api/evaluation` check).
