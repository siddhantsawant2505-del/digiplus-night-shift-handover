export type TimezoneMode = "IST" | "UTC";

export interface HandoverPayload {
  handover_ref?: string;
}

export interface DownInterval {
  ts: string;
  avail_sec: number;
}

export interface IncidentEvidence {
  cell_id: string;
  n_intervals: number;
  down_intervals: DownInterval[];
}

export interface IncidentRecord {
  incident_id: string;
  site_id: string;
  cell_ids: string[];
  start: string;
  end: string;
  duration_min: number;
  classification: "PLANNED" | "UNPLANNED";
  n_cells: number;
  evidence: IncidentEvidence[];
  ticket: string | null;
}

export interface IncidentsResponse extends HandoverPayload {
  incidents: IncidentRecord[];
  count: number;
}

export interface CellRecord {
  cell_id: string;
  site_id: string;
  cluster: string;
  vendor: "ALPHA" | "BRAVO" | "CHARLIE" | string;
  band_mhz: number;
  status: string;
  decommissioned_at: string | null;
  traffic_bytes: number;
  is_sleeping: boolean;
}

export interface CellsResponse extends HandoverPayload {
  cells: CellRecord[];
  count: number;
}

export interface TimelineResponse extends HandoverPayload {
  timeline: Record<string, string>;
  count: number;
}

export interface SleepingSiblingEvidence {
  cell_id: string;
  traffic_bytes: number;
  traffic_gb: number;
  rrc_mean: number;
}

export interface SleepingEvidence {
  intervals?: number;
  available_intervals?: number;
  duration_hours?: number;
  availability_pct?: number;
  day1_traffic_bytes?: number;
  day2_traffic_bytes?: number;
  day1_rrc_mean?: number;
  day2_rrc_mean?: number;
  prb_util_mean?: number | null;
  drop_calls?: number;
  active_siblings?: number;
  siblings?: SleepingSiblingEvidence[];
}

export interface SleepingCellRecord {
  cell_id: string;
  site_id: string;
  availability_pct?: number;
  day1_traffic_bytes?: number;
  day2_traffic_bytes?: number;
  day1_traffic_gb?: number;
  day2_traffic_gb?: number;
  start?: string;
  end?: string;
  time_range?: string;
  confidence?: number;
  reason?: string;
  reasons: string[];
  evidence: SleepingEvidence;
}

export interface NearMissRecord {
  cell_id: string;
  site_id: string;
  availability_pct?: number;
  day1_traffic_bytes?: number;
  day2_traffic_bytes?: number;
  time_range?: string;
  intervals?: number;
  reason: string;
}

export interface SleepingCellsResponse extends HandoverPayload {
  sleeping_cells: SleepingCellRecord[];
  count: number;
  near_misses?: NearMissRecord[];
}

export interface EvaluationBaseline {
  A1: number;
  A2: number;
  A3: number;
  A4: number;
  A5: string;
}

export interface EvaluationResponse extends HandoverPayload {
  A1: number;
  A2: number;
  A3: number;
  A4: number;
  A5: string;
  A6: number | "PENDING";
  A7: number | "PENDING";
  baseline?: EvaluationBaseline;
}

export interface BenchmarkRecord {
  workers: number;
  rows: number;
  seconds: number;
  rows_per_sec: number;
  env: {
    cpu_count?: number;
    python_version?: string;
    os?: string;
  };
}

export interface BenchmarkResponse extends HandoverPayload {
  benchmark: BenchmarkRecord[];
  count: number;
}

export interface TrafficResponse extends HandoverPayload {
  traffic_per_cell: Record<string, number>;
  total_bytes: number;
  total_gb: number;
  count: number;
}

export interface SummaryResponse extends HandoverPayload {
  clean_summary: {
    rows_read?: number;
    clean_readings?: number;
    duplicates_removed?: number;
    late_rows?: number;
    dedupe_seconds?: number;
    total_seconds?: number;
    missing_prb_readings?: number;
  };
  prb_summary: {
    sum?: number;
    count?: number;
    mean?: number;
  };
  total_traffic_bytes: number;
  total_traffic_gb: number;
  incidents_count: number;
  sleeping_cells_count: number;
}
