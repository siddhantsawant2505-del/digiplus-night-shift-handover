# Data dictionary (raw NOC data)

| FILE | COLUMN | MEANING |
| --- | --- | --- |
| kpi_5min | ingest_seq | Arrival order. Increases down the file. |
| kpi_5min | ts | Start of the 5-minute interval, UTC. |
| kpi_5min | cell_id | Site id, a dash, sector number. |
| kpi_5min | dl_bytes_total | Running downlink byte counter (R3). |
| kpi_5min | prb_util | PRB utilisation. ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1. |
| kpi_5min | rrc_conn | Average connected users. |
| kpi_5min | drop_calls, call_attempts | Calls dropped and attempted. |
| kpi_5min | avail_sec | Seconds available in the interval, 0 to 300. |
| cells | cell_id, site_id, cluster, vendor, band_mhz | All cells that exist. |
| cells | status, decommissioned_at | A decommissioned cell stops sending at this UTC time. That is not a fault. |
| maintenance | ticket, site_id, activity | Approved windows. Approved does not mean the work happened. |
| maintenance | start_ist, end_ist | India time (UTC+05:30). |

Output contract addendum: every JSON document your API returns must include the top-level field "handover_ref" with the value "NOC-5346".
