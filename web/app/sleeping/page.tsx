"use client";

import { Fragment, useCallback, useEffect, useMemo, useState } from "react";
import { Badge } from "@/components/Badge";
import { HorizontalRankedChart, type RankedBarItem } from "@/components/Charts";
import { DataState } from "@/components/DataState";
import { Table } from "@/components/Table";
import { apiFetch } from "@/lib/api";
import { formatTimestamp } from "@/lib/time";
import { useTimezone } from "@/lib/tz";
import type {
  NearMissRecord,
  SleepingCellRecord,
  SleepingCellsResponse,
} from "@/lib/types";

export default function SleepingPage() {
  const { tz } = useTimezone();
  const [cells, setCells] = useState<SleepingCellRecord[]>([]);
  const [nearMisses, setNearMisses] = useState<NearMissRecord[] | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set());

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await apiFetch<SleepingCellsResponse>("/api/sleeping-cells");
      setCells(res.sleeping_cells);
      setNearMisses(Array.isArray(res.near_misses) ? res.near_misses : null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch sleeping cells");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const maxTrafficGb = useMemo(() => {
    let max = 1;
    for (const c of cells) {
      const d1 =
        c.day1_traffic_gb ??
        (c.day1_traffic_bytes !== undefined ? c.day1_traffic_bytes / 1e9 : 0);
      const d2 =
        c.day2_traffic_gb ??
        (c.day2_traffic_bytes !== undefined ? c.day2_traffic_bytes / 1e9 : 0);
      max = Math.max(max, d1, d2);
    }
    return max;
  }, [cells]);

  const { day1TrafficBars, day1RrcBars } = useMemo(() => {
    const trafficItems: RankedBarItem[] = cells
      .map((c) => {
        const d1 =
          c.day1_traffic_gb ??
          (c.day1_traffic_bytes !== undefined ? c.day1_traffic_bytes / 1e9 : 0);
        const d2 =
          c.day2_traffic_gb ??
          (c.day2_traffic_bytes !== undefined ? c.day2_traffic_bytes / 1e9 : 0);
        return {
          id: c.cell_id,
          label: c.cell_id,
          value: d1,
          displayValue: `${d1.toFixed(2)} -> ${d2.toFixed(2)} GB`,
          color: "#1E40AF",
          meta: `${c.evidence.intervals ?? 0} slots`,
        };
      })
      .sort((a, b) => b.value - a.value);

    const rrcItems: RankedBarItem[] = cells
      .map((c) => {
        const d1Rrc = c.evidence.day1_rrc_mean ?? 0;
        const d2Rrc = c.evidence.day2_rrc_mean ?? 0;
        return {
          id: c.cell_id,
          label: c.cell_id,
          value: d1Rrc,
          displayValue: `${d1Rrc.toFixed(1)} -> ${d2Rrc.toFixed(1)}`,
          color: "#B45309",
          meta: `${(c.evidence.prb_util_mean ?? 0).toFixed(2)}% PRB`,
        };
      })
      .sort((a, b) => b.value - a.value);

    return { day1TrafficBars: trafficItems, day1RrcBars: rrcItems };
  }, [cells]);

  function toggle(cid: string) {
    setExpanded((prev) => {
      const next = new Set(prev);
      if (next.has(cid)) next.delete(cid);
      else next.add(cid);
      return next;
    });
  }

  return (
    <div className="space-y-4">
      <div>
        <h2 className="text-lg font-semibold text-noc-ink">Sleeping Cells (Day 2 Anomalies)</h2>
        <p className="text-xs text-noc-muted">
          Cells that stayed available (avail_sec &gt; 0) with zero/near-zero DL traffic and RRC on Day 2, while Day 1 same-slot traffic and sibling cells were busy.
        </p>
      </div>

      <DataState
        loading={loading}
        error={error}
        empty={!loading && !error && cells.length === 0}
        emptyTitle="No sleeping cells reported"
        emptyDescription="Ensure the sleeping-cell detector has written data/output/sleeping_cells.json."
        onRetry={() => void load()}
      >
        {cells.length > 0 && (
          <div className="grid gap-4 lg:grid-cols-2">
            <HorizontalRankedChart
              title="Same time-of-day window: Day 1 baseline GB -> Day 2 silent GB"
              insight={`${cells.length} sleeping cells dropped from ${Math.min(...day1TrafficBars.map((b) => b.value)).toFixed(1)}–${Math.max(...day1TrafficBars.map((b) => b.value)).toFixed(1)} GB to 0.00 GB`}
              items={day1TrafficBars}
            />
            <HorizontalRankedChart
              title="Mean RRC connected users in same window: Day 1 -> Day 2"
              insight="Active RRC sessions collapsed to 0.0 while avail_sec remained >= 98.9%"
              items={day1RrcBars}
            />
          </div>
        )}

        <Table
          caption="Detected sleeping cells"
          columns={[
            { key: "cell", label: "Cell ID" },
            { key: "site", label: "Site" },
            { key: "avail", label: "Availability", align: "right" },
            { key: "traffic", label: "Day 1 vs Day 2 Traffic (GB)" },
            { key: "period", label: `Time Period (${tz})` },
            { key: "reason", label: "Plain-English Reason" },
            { key: "ev", label: "Evidence", align: "right" },
          ]}
        >
          {cells.map((item) => {
            const availPct = item.availability_pct ?? item.evidence.availability_pct ?? 100;
            const d1Gb =
              item.day1_traffic_gb ??
              (item.day1_traffic_bytes !== undefined ? item.day1_traffic_bytes / 1e9 : 0);
            const d2Gb =
              item.day2_traffic_gb ??
              (item.day2_traffic_bytes !== undefined ? item.day2_traffic_bytes / 1e9 : 0);
            const isOpen = expanded.has(item.cell_id);

            return (
              <Fragment key={item.cell_id}>
                <tr className="hover:bg-noc-canvas align-top">
                  <td className="px-3.5 py-3 font-mono text-xs font-semibold text-noc-ink whitespace-nowrap">
                    {item.cell_id}
                  </td>
                  <td className="px-3.5 py-3 font-mono text-xs text-noc-muted whitespace-nowrap">
                    {item.site_id}
                  </td>
                  <td className="px-3.5 py-3 text-right font-mono text-xs tabular-nums whitespace-nowrap">
                    <Badge tone="green">{availPct.toFixed(1)}%</Badge>
                  </td>
                  <td className="px-3.5 py-3 min-w-[210px]">
                    <div className="space-y-1.5 font-mono text-[11px] tabular-nums">
                      <div className="flex items-center gap-2">
                        <span className="w-7 text-noc-muted">D1</span>
                        <div className="h-2 flex-1 rounded bg-noc-subtle">
                          <div
                            className="h-2 rounded bg-noc-accent"
                            style={{ width: `${Math.max(2, (d1Gb / maxTrafficGb) * 100)}%` }}
                          />
                        </div>
                        <span className="w-16 text-right">{d1Gb.toFixed(2)} GB</span>
                      </div>
                      <div className="flex items-center gap-2">
                        <span className="w-7 text-noc-muted">D2</span>
                        <div className="h-2 flex-1 rounded bg-noc-subtle">
                          <div
                            className="h-2 rounded bg-noc-down"
                            style={{ width: `${d2Gb > 0 ? Math.max(2, (d2Gb / maxTrafficGb) * 100) : 0}%` }}
                          />
                        </div>
                        <span className="w-16 text-right text-noc-down">{d2Gb.toFixed(2)} GB</span>
                      </div>
                    </div>
                  </td>
                  <td className="px-3.5 py-3 font-mono text-xs tabular-nums whitespace-nowrap">
                    {item.start && item.end ? (
                      <div>
                        <div>{formatTimestamp(item.start, tz)}</div>
                        <div className="text-noc-muted">to {formatTimestamp(item.end, tz)}</div>
                      </div>
                    ) : (
                      item.time_range ?? "-"
                    )}
                  </td>
                  <td className="px-3.5 py-3 text-xs leading-relaxed text-noc-ink max-w-md">
                    {item.reason ?? item.reasons[0] ?? "-"}
                  </td>
                  <td className="px-3.5 py-3 text-right">
                    <button
                      type="button"
                      aria-expanded={isOpen}
                      onClick={() => toggle(item.cell_id)}
                      className="rounded border border-noc-border bg-noc-surface px-2.5 py-1 text-xs font-medium text-noc-ink hover:bg-noc-subtle focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
                    >
                      {isOpen ? "Hide" : "Evidence"}
                    </button>
                  </td>
                </tr>
                {isOpen && (
                  <tr className="bg-noc-canvas">
                    <td colSpan={7} className="px-4 py-3">
                      <div className="grid gap-3 md:grid-cols-2">
                        <div className="rounded border border-noc-border bg-noc-surface p-3 text-xs">
                          <div className="font-semibold text-noc-muted">Slot Metrics</div>
                          <dl className="mt-2 grid grid-cols-2 gap-y-1 font-mono text-[11px]">
                            <dt className="text-noc-muted">Intervals</dt>
                            <dd>{item.evidence.intervals ?? item.evidence.available_intervals ?? "-"}</dd>
                            <dt className="text-noc-muted">Day 1 mean RRC</dt>
                            <dd>{item.evidence.day1_rrc_mean ?? "-"}</dd>
                            <dt className="text-noc-muted">Day 2 mean RRC</dt>
                            <dd>{item.evidence.day2_rrc_mean ?? "-"}</dd>
                            <dt className="text-noc-muted">Mean PRB (%)</dt>
                            <dd>{item.evidence.prb_util_mean ?? "-"}</dd>
                            <dt className="text-noc-muted">Drop calls</dt>
                            <dd>{item.evidence.drop_calls ?? 0}</dd>
                            <dt className="text-noc-muted">Confidence</dt>
                            <dd>{item.confidence ?? "-"}</dd>
                          </dl>
                        </div>

                        <div className="rounded border border-noc-border bg-noc-surface p-3 text-xs">
                          <div className="font-semibold text-noc-muted">
                            Active Siblings in Same Window
                          </div>
                          {item.evidence.siblings && item.evidence.siblings.length > 0 ? (
                            <ul className="mt-2 space-y-1.5 font-mono text-[11px]">
                              {item.evidence.siblings.map((sib) => (
                                <li
                                  key={sib.cell_id}
                                  className="flex items-center justify-between rounded bg-noc-canvas px-2 py-1"
                                >
                                  <span className="font-semibold">{sib.cell_id}</span>
                                  <span>
                                    {sib.traffic_gb.toFixed(2)} GB · rrc={sib.rrc_mean}
                                  </span>
                                </li>
                              ))}
                            </ul>
                          ) : (
                            <p className="mt-2 text-noc-muted">No sibling breakdown in payload.</p>
                          )}
                        </div>
                      </div>
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </Table>
      </DataState>

      {nearMisses !== null && (
        <details className="rounded-lg border border-noc-border bg-noc-surface p-4">
          <summary className="flex cursor-pointer items-center justify-between text-sm font-semibold text-noc-ink">
            <span>Near Misses ({nearMisses.length})</span>
            <Badge tone="amber">NOT part of the answer</Badge>
          </summary>
          <p className="mt-2 text-xs text-noc-muted">
            Excluded because Day 1 same-slot baseline or sibling activity failed precision rules (e.g., naturally quiet cells).
          </p>
          {nearMisses.length > 0 && (
            <ul className="mt-3 space-y-1.5 font-mono text-xs">
              {nearMisses.map((nm) => (
                <li
                  key={`${nm.cell_id}-${nm.time_range ?? ""}`}
                  className="flex flex-wrap items-center justify-between gap-2 rounded bg-noc-canvas px-3 py-2"
                >
                  <span className="font-semibold">{nm.cell_id}</span>
                  <span className="text-noc-muted">{nm.reason}</span>
                </li>
              ))}
            </ul>
          )}
        </details>
      )}
    </div>
  );
}
