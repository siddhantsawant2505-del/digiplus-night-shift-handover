"use client";

import Link from "next/link";
import { Fragment, Suspense, useCallback, useEffect, useMemo, useState } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { Badge } from "@/components/Badge";
import {
  HorizontalRankedChart,
  StackedColumnChart,
  type RankedBarItem,
  type StackedBucket,
} from "@/components/Charts";
import { DataState } from "@/components/DataState";
import { Table } from "@/components/Table";
import { apiFetch } from "@/lib/api";
import {
  formatDuration,
  formatTimestamp,
  GRID_START_UTC_MS,
} from "@/lib/time";
import { useTimezone } from "@/lib/tz";
import type {
  IncidentRecord,
  IncidentsResponse,
  SummaryResponse,
} from "@/lib/types";

function IncidentsView() {
  const router = useRouter();
  const pathname = usePathname();
  const searchParams = useSearchParams();
  const { tz } = useTimezone();

  const classificationFilter = searchParams.get("classification") ?? "ALL";
  const siteFilter = searchParams.get("site") ?? "";

  const [incidents, setIncidents] = useState<IncidentRecord[]>([]);
  const [summary, setSummary] = useState<SummaryResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [expandedIds, setExpandedIds] = useState<Set<string>>(() => new Set());

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [incRes, sumRes] = await Promise.all([
        apiFetch<IncidentsResponse>("/api/incidents?limit=1000"),
        apiFetch<SummaryResponse>("/api/summary"),
      ]);
      setIncidents(incRes.incidents);
      setSummary(sumRes);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch incidents");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  function updateQuery(nextClass: string, nextSite: string) {
    const params = new URLSearchParams(searchParams.toString());
    if (nextClass && nextClass !== "ALL") {
      params.set("classification", nextClass);
    } else {
      params.delete("classification");
    }
    if (nextSite.trim()) {
      params.set("site", nextSite);
    } else {
      params.delete("site");
    }
    const qs = params.toString();
    router.replace(qs ? `${pathname}?${qs}` : pathname, { scroll: false });
  }

  const filtered = useMemo(() => {
    const siteNeedle = siteFilter.trim().toLowerCase();
    return incidents.filter((inc) => {
      if (classificationFilter !== "ALL" && inc.classification !== classificationFilter) {
        return false;
      }
      if (siteNeedle && !inc.site_id.toLowerCase().includes(siteNeedle)) {
        return false;
      }
      return true;
    });
  }, [incidents, classificationFilter, siteFilter]);

  const counts = useMemo(() => {
    let planned = 0;
    let unplanned = 0;
    let totalMin = 0;
    for (const inc of incidents) {
      totalMin += inc.duration_min;
      if (inc.classification === "PLANNED") planned++;
      else unplanned++;
    }
    const unplannedPct =
      incidents.length > 0 ? Math.round((unplanned / incidents.length) * 100) : 0;
    return { total: incidents.length, planned, unplanned, totalMin, unplannedPct };
  }, [incidents]);

  const { hourlyBuckets, hourlyInsight, topSites } = useMemo(() => {
    const istOffsetMs = tz === "IST" ? 330 * 60 * 1000 : 0;
    const buckets: StackedBucket[] = Array.from({ length: 48 }, (_, h) => {
      const utcMs = GRID_START_UTC_MS + h * 3600 * 1000;
      const d = new Date(utcMs + istOffsetMs);
      const hr = String(d.getUTCHours()).padStart(2, "0");
      const day = String(d.getUTCDate()).padStart(2, "0");
      return {
        label: `${hr}:00`,
        sublabel: `${day} Dec ${hr}:00 ${tz}`,
        primary: 0,
        secondary: 0,
        isBoundary: h === 24,
      };
    });

    const siteTotals = new Map<
      string,
      { duration: number; unplanned: number; planned: number; cells: Set<string> }
    >();

    for (const inc of incidents) {
      const startMs = Date.parse(inc.start);
      if (!Number.isNaN(startMs)) {
        const hrIdx = Math.floor((startMs - GRID_START_UTC_MS) / (3600 * 1000));
        if (hrIdx >= 0 && hrIdx < 48) {
          if (inc.classification === "PLANNED") buckets[hrIdx].secondary += 1;
          else buckets[hrIdx].primary += 1;
        }
      }

      const prev = siteTotals.get(inc.site_id) ?? {
        duration: 0,
        unplanned: 0,
        planned: 0,
        cells: new Set<string>(),
      };
      prev.duration += inc.duration_min;
      if (inc.classification === "PLANNED") prev.planned += 1;
      else prev.unplanned += 1;
      for (const cid of inc.cell_ids) prev.cells.add(cid);
      siteTotals.set(inc.site_id, prev);
    }

    let peakBucket = buckets[0];
    let peakCount = 0;
    for (const b of buckets) {
      const tot = b.primary + b.secondary;
      if (tot > peakCount) {
        peakCount = tot;
        peakBucket = b;
      }
    }

    const insight =
      peakCount > 0
        ? `Peak outage window: ${peakBucket.sublabel} (${peakCount} incidents)`
        : "No outage incidents recorded in the 48h window";

    const ranked: RankedBarItem[] = [...siteTotals.entries()]
      .sort((a, b) => b[1].duration - a[1].duration)
      .slice(0, 8)
      .map(([siteId, info]) => ({
        id: siteId,
        label: siteId,
        value: info.duration,
        displayValue: formatDuration(info.duration),
        color: info.unplanned > 0 ? "#B91C1C" : "#15803D",
        meta: `${info.cells.size} cell${info.cells.size === 1 ? "" : "s"}`,
      }));

    return { hourlyBuckets: buckets, hourlyInsight: insight, topSites: ranked };
  }, [incidents, tz]);

  function toggleRow(id: string) {
    setExpandedIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h2 className="text-lg font-semibold text-noc-ink">Outage Incidents &amp; Shift Overview</h2>
          <p className="text-xs text-noc-muted">
            Consecutive down runs (avail_sec = 0) consolidated per site and checked against IST maintenance windows.
          </p>
        </div>

        {/* URL-synced filters */}
        <div className="flex flex-wrap items-center gap-3">
          <label className="flex items-center gap-1.5 text-xs font-medium text-noc-muted">
            <span>Classification</span>
            <select
              aria-label="Filter by classification"
              value={classificationFilter}
              onChange={(e) => updateQuery(e.target.value, siteFilter)}
              className="rounded-md border border-noc-border bg-noc-surface px-2.5 py-1.5 text-xs text-noc-ink focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
            >
              <option value="ALL">All</option>
              <option value="UNPLANNED">UNPLANNED</option>
              <option value="PLANNED">PLANNED</option>
            </select>
          </label>

          <label className="flex items-center gap-1.5 text-xs font-medium text-noc-muted">
            <span>Site</span>
            <input
              type="search"
              aria-label="Search by site ID"
              placeholder="e.g. MH8688"
              value={siteFilter}
              onChange={(e) => updateQuery(classificationFilter, e.target.value)}
              className="w-40 rounded-md border border-noc-border bg-noc-surface px-2.5 py-1.5 text-xs font-mono text-noc-ink placeholder:text-noc-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
            />
          </label>
        </div>
      </div>

      {/* Handover Summary Strip */}
      <div className="grid grid-cols-2 gap-3 md:grid-cols-5">
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Total Incidents</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-ink">
            {counts.total}
          </div>
          <div className="mt-0.5 text-[11px] text-noc-muted">
            {formatDuration(counts.totalMin)} cumulative
          </div>
        </div>
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Unplanned Outages</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-down">
            {counts.unplanned}
          </div>
          <div className="mt-0.5 text-[11px] text-noc-muted">
            {counts.unplannedPct}% of incidents
          </div>
        </div>
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Planned Maintenance</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-up">
            {counts.planned}
          </div>
          <div className="mt-0.5 text-[11px] text-noc-muted">
            Fully covered by IST tickets
          </div>
        </div>
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Mean PRB / Traffic</div>
          <div className="mt-1 text-xl font-semibold tabular-nums font-mono text-noc-ink">
            {summary?.prb_summary?.mean !== undefined
              ? `${summary.prb_summary.mean.toFixed(2)}%`
              : "-"}
          </div>
          <div className="mt-0.5 text-[11px] font-mono text-noc-muted">
            {summary ? `${summary.total_traffic_gb.toLocaleString()} GB total` : "-"}
          </div>
        </div>
        <Link
          href="/sleeping"
          className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3 hover:border-noc-accent"
        >
          <div className="text-xs font-medium text-noc-muted">Sleeping Cells</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-partial">
            {summary?.sleeping_cells_count ?? "-"}
          </div>
          <div className="mt-0.5 text-[11px] text-noc-accent">
            Inspect Day 2 silent cells
          </div>
        </Link>
      </div>

      {/* Operational Graphs */}
      {!loading && !error && incidents.length > 0 && (
        <div className="grid gap-4 lg:grid-cols-2">
          <StackedColumnChart
            title={`48-hour incident start histogram (${tz}) · vertical line = Day 2 UTC boundary`}
            insight={hourlyInsight}
            buckets={hourlyBuckets}
            primaryLabel="Unplanned"
            secondaryLabel="Planned"
          />
          <HorizontalRankedChart
            title="Click a site bar to filter the incident table below"
            insight={
              topSites[0]
                ? `${topSites[0].label} had the longest outage (${topSites[0].displayValue})`
                : "Top Sites by Outage Duration"
            }
            items={topSites}
            onSelectItem={(siteId) =>
              updateQuery(classificationFilter, siteFilter === siteId ? "" : siteId)
            }
          />
        </div>
      )}

      <DataState
        loading={loading}
        error={error}
        empty={!loading && !error && filtered.length === 0}
        emptyTitle="No incidents match the active filters"
        emptyDescription="Clear the site search or switch classification back to All."
        onRetry={() => void load()}
      >
        <Table
          caption="Consolidated cell outage incidents"
          columns={[
            { key: "id", label: "Incident ID" },
            { key: "site", label: "Site" },
            { key: "cells", label: "Affected Cells" },
            { key: "start", label: `Start (${tz})` },
            { key: "end", label: `End (${tz})` },
            { key: "duration", label: "Duration", align: "right" },
            { key: "class", label: "Classification" },
            { key: "ticket", label: "Ticket" },
            { key: "expand", label: "Evidence", align: "right" },
          ]}
        >
          {filtered.map((inc) => {
            const expanded = expandedIds.has(inc.incident_id);
            return (
              <Fragment key={inc.incident_id}>
                <tr className="hover:bg-noc-canvas">
                  <td className="px-3.5 py-2.5 font-mono text-xs font-semibold text-noc-ink">
                    {inc.incident_id}
                  </td>
                  <td className="px-3.5 py-2.5 font-mono text-xs text-noc-ink">
                    {inc.site_id}
                  </td>
                  <td className="px-3.5 py-2.5">
                    <div className="flex flex-wrap items-center gap-1">
                      <span className="mr-1 font-mono text-xs font-semibold text-noc-muted">
                        ({inc.n_cells})
                      </span>
                      {inc.cell_ids.map((cid) => (
                        <Badge key={cid} tone="slate" className="font-mono">
                          {cid}
                        </Badge>
                      ))}
                    </div>
                  </td>
                  <td className="px-3.5 py-2.5 font-mono text-xs tabular-nums whitespace-nowrap">
                    {formatTimestamp(inc.start, tz)}
                  </td>
                  <td className="px-3.5 py-2.5 font-mono text-xs tabular-nums whitespace-nowrap">
                    {formatTimestamp(inc.end, tz)}
                  </td>
                  <td className="px-3.5 py-2.5 text-right font-mono text-xs tabular-nums whitespace-nowrap">
                    {formatDuration(inc.duration_min)}
                  </td>
                  <td className="px-3.5 py-2.5">
                    <Badge tone={inc.classification === "PLANNED" ? "green" : "red"}>
                      {inc.classification}
                    </Badge>
                  </td>
                  <td className="px-3.5 py-2.5 font-mono text-xs text-noc-muted">
                    {inc.ticket ?? "-"}
                  </td>
                  <td className="px-3.5 py-2.5 text-right">
                    <button
                      type="button"
                      aria-expanded={expanded}
                      onClick={() => toggleRow(inc.incident_id)}
                      className="rounded border border-noc-border bg-noc-surface px-2.5 py-1 text-xs font-medium text-noc-ink hover:bg-noc-subtle focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
                    >
                      {expanded ? "Hide" : "Inspect"}
                    </button>
                  </td>
                </tr>
                {expanded && (
                  <tr className="bg-noc-canvas">
                    <td colSpan={9} className="px-4 py-3">
                      <div className="space-y-3">
                        <div className="text-xs font-semibold text-noc-muted">
                          Per-cell down interval evidence ({inc.evidence.length} cell
                          {inc.evidence.length === 1 ? "" : "s"})
                        </div>
                        <div className="grid gap-3 md:grid-cols-2 lg:grid-cols-3">
                          {inc.evidence.map((ev) => (
                            <div
                              key={ev.cell_id}
                              className="rounded-md border border-noc-border bg-noc-surface p-3"
                            >
                              <div className="flex items-center justify-between border-b border-noc-border pb-1.5">
                                <span className="font-mono text-xs font-semibold text-noc-ink">
                                  {ev.cell_id}
                                </span>
                                <span className="font-mono text-[11px] text-noc-muted">
                                  {ev.n_intervals} intervals
                                </span>
                              </div>
                              <ul className="mt-2 max-h-40 space-y-1 overflow-y-auto pr-2 font-mono text-[11px] tabular-nums">
                                {ev.down_intervals.map((iv) => (
                                  <li
                                    key={iv.ts}
                                    className="flex items-center justify-between text-noc-muted"
                                  >
                                    <span>{formatTimestamp(iv.ts, tz)}</span>
                                    <span className="text-noc-down">avail_sec={iv.avail_sec}</span>
                                  </li>
                                ))}
                              </ul>
                            </div>
                          ))}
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
    </div>
  );
}

export default function IncidentsPage() {
  return (
    <Suspense fallback={<DataState loading error={null} empty={false}>{null}</DataState>}>
      <IncidentsView />
    </Suspense>
  );
}
