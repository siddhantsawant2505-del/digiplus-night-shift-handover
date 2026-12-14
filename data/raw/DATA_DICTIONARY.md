# Data dictionary (raw NOC data)

| FILE | COLUMN | MEANING |
| --- | --- | --- |
| kpi_5min | ingest_seq | Arrival order. Increases down the file. |
| kpi_5min | ts | Start of the 5-minute interval, UTC. |
| kpi_5min | cell_id | Site id, a dash, sector number. |
| kpi_5min | dl_bytes_total | Running downlink byte counter (R3). |
| kpi_5min | prb_util | PRB utilisation. ALPHA and BRAVO send a percentage. CHARLIE sends a ratio from 0 to 1. |
| kpi_5min | rrc_conn | Average connected users. |
| kpi_5min | drop_calls, call_attempts | Calls dropped and attempted. |
| kpi_5min | avail_sec | Seconds available in the interval, 0 to 300. |
| cells | cell_id, site_id, cluster, vendor, band_mhz | All cells that exist. |
| cells | status, decommissioned_at | A decommissioned cell stops sending at this UTC time. That is not a fault. |
| maintenance | ticket, site_id, activity | Approved windows. Approved does not mean the work happened. |
| maintenance | start_ist, end_ist | India time (UTC+05:30). |

Output contract addendum: every JSON document your API returns must include the top-level field "handover_ref" with the value "NOC-5346".

## Corrections

- 2026-12-14, prb_util units: the original text said "ALPHA and CHARLIE send a percentage.
  BRAVO sends a ratio from 0 to 1". That was wrong. The data shows ALPHA max 99.5 and
  BRAVO max 99.5 (percent), and CHARLIE max 0.995 (ratio). The line above now says
  ALPHA and BRAVO send a percentage and CHARLIE sends a 0-1 ratio.
  ingest.iter_readings scales CHARLIE values by 100 at parse time.
