"use client";

import Link from "next/link";
import { Suspense, useCallback, useEffect, useMemo, useState } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { Badge } from "@/components/Badge";
import { NetworkTrendChart, type TrendPoint } from "@/components/Charts";
import { DataState } from "@/components/DataState";
import { Heatmap } from "@/components/Heatmap";
import { apiFetch } from "@/lib/api";
import { formatDuration, formatIntervalIndex, TOTAL_INTERVALS } from "@/lib/time";
import { useTimezone } from "@/lib/tz";
import type {
  CellRecord,
  CellsResponse,
  IncidentRecord,
  IncidentsResponse,
  TimelineResponse,
} from "@/lib/types";

type StatusFilter = "all" | "has_down" | "has_missing" | "decommissioned" | "sleeping";

interface DownRunSummary {
  startIdx: number;
  endIdx: number;
  intervals: number;
}

function extractDownRuns(timeline: string): DownRunSummary[] {
  const runs: DownRunSummary[] = [];
  let start: number | null = null;
  for (let i = 0; i < timeline.length; i++) {
    if (timeline[i] === "D") {
      if (start === null) start = i;
    } else if (start !== null) {
      runs.push({ startIdx: start, endIdx: i, intervals: i - start });
      start = null;
    }
  }
  if (start !== null) {
    runs.push({ startIdx: start, endIdx: timeline.length, intervals: timeline.length - start });
  }
  return runs;
}

function countStates(timeline: string): Record<"U" | "D" | "M" | "P", number> {
  const counts = { U: 0, D: 0, M: 0, P: 0 };
  for (let i = 0; i < timeline.length; i++) {
    const ch = timeline[i];
    if (ch === "U" || ch === "D" || ch === "M" || ch === "P") {
      counts[ch]++;
    }
  }
  return counts;
}

function TimelineView() {
  const router = useRouter();
  const pathname = usePathname();
  const searchParams = useSearchParams();
  const { tz } = useTimezone();

  const siteFilter = searchParams.get("site") ?? "";
  const vendorFilter = searchParams.get("vendor") ?? "ALL";
  const statusFilter = (searchParams.get("status") ?? "all") as StatusFilter;
  const showIncidents = searchParams.get("incidents") !== "0";
  const showMaintenance = searchParams.get("maint") === "1";
  const selectedCellId = searchParams.get("cell");

  const [cells, setCells] = useState<CellRecord[]>([]);
  const [timelineMap, setTimelineMap] = useState<Record<string, string>>({});
  const [incidents, setIncidents] = useState<IncidentRecord[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [tlRes, cellsRes, incRes] = await Promise.all([
        apiFetch<TimelineResponse>("/api/timeline?limit=500"),
        apiFetch<CellsResponse>("/api/cells?limit=500"),
        apiFetch<IncidentsResponse>("/api/incidents?limit=1000"),
      ]);
      setTimelineMap(tlRes.timeline);
      setCells(cellsRes.cells);
      setIncidents(incRes.incidents);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load timeline");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  function setParams(updates: Record<string, string | null>) {
    const params = new URLSearchParams(searchParams.toString());
    for (const [k, v] of Object.entries(updates)) {
      if (v === null || v === "") params.delete(k);
      else params.set(k, v);
    }
    const qs = params.toString();
    router.replace(qs ? `${pathname}?${qs}` : pathname, { scroll: false });
  }

  const filteredCells = useMemo(() => {
    const needle = siteFilter.trim().toLowerCase();
    return cells.filter((c) => {
      if (
        needle &&
        !c.site_id.toLowerCase().includes(needle) &&
        !c.cell_id.toLowerCase().includes(needle)
      ) {
        return false;
      }
      if (vendorFilter !== "ALL" && c.vendor.toUpperCase() !== vendorFilter) {
        return false;
      }
      const tl = timelineMap[c.cell_id] ?? "";
      if (statusFilter === "has_down" && !tl.includes("D")) return false;
      if (statusFilter === "has_missing" && !tl.includes("M")) return false;
      if (
        statusFilter === "decommissioned" &&
        c.status.toLowerCase() !== "decommissioned" &&
        c.decommissioned_at === null
      ) {
        return false;
      }
      if (statusFilter === "sleeping" && !c.is_sleeping) return false;
      return true;
    });
  }, [cells, timelineMap, siteFilter, vendorFilter, statusFilter]);

  const selectedCell = useMemo(
    () => (selectedCellId ? cells.find((c) => c.cell_id === selectedCellId) ?? null : null),
    [cells, selectedCellId]
  );

  const selectedDetails = useMemo(() => {
    if (!selectedCell) return null;
    const tl = timelineMap[selectedCell.cell_id] ?? "";
    const counts = countStates(tl);
    const downRuns = extractDownRuns(tl);
    const cellIncidents = incidents.filter((inc) => inc.cell_ids.includes(selectedCell.cell_id));
    const siblings = cells
      .filter((c) => c.site_id === selectedCell.site_id && c.cell_id !== selectedCell.cell_id)
      .sort((a, b) => a.cell_id.localeCompare(b.cell_id));
    const isDecommissioned =
      selectedCell.status.toLowerCase() === "decommissioned" ||
      selectedCell.decommissioned_at !== null;
    return { tl, counts, downRuns, cellIncidents, siblings, isDecommissioned };
  }, [selectedCell, timelineMap, incidents, cells]);

  const { trendPoints, trendInsight, vendorStats } = useMemo(() => {
    const downCounts = new Array<number>(TOTAL_INTERVALS).fill(0);
    const missingCounts = new Array<number>(TOTAL_INTERVALS).fill(0);
    const vendors = new Map<string, number>();

    for (const c of filteredCells) {
      vendors.set(c.vendor, (vendors.get(c.vendor) ?? 0) + 1);
      const tl = timelineMap[c.cell_id] ?? "";
      for (let i = 0; i < Math.min(tl.length, TOTAL_INTERVALS); i++) {
        if (tl[i] === "D") downCounts[i] += 1;
        else if (tl[i] === "M") missingCounts[i] += 1;
      }
    }

    let peakDown = 0;
    let peakDownIdx = 0;
    const pts: TrendPoint[] = Array.from({ length: TOTAL_INTERVALS }, (_, idx) => {
      if (downCounts[idx] > peakDown) {
        peakDown = downCounts[idx];
        peakDownIdx = idx;
      }
      return {
        index: idx,
        label: formatIntervalIndex(idx, tz),
        down: downCounts[idx],
        missing: missingCounts[idx],
      };
    });

    const insight =
      peakDown > 0
        ? `Peak concurrent outage: ${peakDown} cell(s) down at ${formatIntervalIndex(peakDownIdx, tz)}`
        : "Zero down intervals in the active cell selection";

    return {
      trendPoints: pts,
      trendInsight: insight,
      vendorStats: [...vendors.entries()].sort((a, b) => a[0].localeCompare(b[0])),
    };
  }, [filteredCells, timelineMap, tz]);

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h2 className="text-lg font-semibold text-noc-ink">48-Hour Cell Availability Timeline</h2>
          <p className="text-xs text-noc-muted">
            576 five-minute intervals across {cells.length} cells grouped by site. Hover to inspect; click a row to pin details.
          </p>
        </div>

        {/* Color-blind-safe legend with explicit U/D/M/P letter labels */}
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="inline-flex items-center gap-1.5 rounded border border-noc-border bg-noc-surface px-2 py-1">
            <span className="inline-block h-3 w-3 rounded-sm bg-[#15803D]" aria-hidden="true" />
            <span className="font-mono font-semibold">U</span> Up
          </span>
          <span className="inline-flex items-center gap-1.5 rounded border border-noc-border bg-noc-surface px-2 py-1">
            <span className="inline-block h-3 w-3 rounded-sm bg-[#B91C1C]" aria-hidden="true" />
            <span className="font-mono font-semibold">D</span> Down
          </span>
          <span
            className="inline-flex items-center gap-1.5 rounded border border-noc-border bg-noc-surface px-2 py-1"
            title="Missing interval — breaks down runs, never treated as Down"
          >
            <span className="inline-block h-3 w-3 rounded-sm bg-[#94A3B8]" aria-hidden="true" />
            <span className="font-mono font-semibold">M</span> Missing
          </span>
          <span className="inline-flex items-center gap-1.5 rounded border border-noc-border bg-noc-surface px-2 py-1">
            <span className="inline-block h-3 w-3 rounded-sm bg-[#D97706]" aria-hidden="true" />
            <span className="font-mono font-semibold">P</span> Partial
          </span>
        </div>
      </div>

      {/* Filters & Overlay Toggles */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-noc-border bg-noc-surface px-4 py-2.5">
        <div className="flex flex-wrap items-center gap-3">
          <label className="flex items-center gap-1.5 text-xs font-medium text-noc-muted">
            <span>Site / Cell</span>
            <input
              type="search"
              aria-label="Filter by site or cell"
              placeholder="e.g. MH4695"
              value={siteFilter}
              onChange={(e) => setParams({ site: e.target.value || null })}
              className="w-36 rounded-md border border-noc-border bg-noc-canvas px-2.5 py-1 text-xs font-mono text-noc-ink focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
            />
          </label>

          <label className="flex items-center gap-1.5 text-xs font-medium text-noc-muted">
            <span>Vendor</span>
            <select
              aria-label="Filter by vendor"
              value={vendorFilter}
              onChange={(e) =>
                setParams({ vendor: e.target.value === "ALL" ? null : e.target.value })
              }
              className="rounded-md border border-noc-border bg-noc-canvas px-2 py-1 text-xs text-noc-ink focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
            >
              <option value="ALL">All Vendors</option>
              <option value="ALPHA">ALPHA</option>
              <option value="BRAVO">BRAVO</option>
              <option value="CHARLIE">CHARLIE</option>
            </select>
          </label>

          <label className="flex items-center gap-1.5 text-xs font-medium text-noc-muted">
            <span>Status</span>
            <select
              aria-label="Filter by cell state"
              value={statusFilter}
              onChange={(e) =>
                setParams({ status: e.target.value === "all" ? null : e.target.value })
              }
              className="rounded-md border border-noc-border bg-noc-canvas px-2 py-1 text-xs text-noc-ink focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent"
            >
              <option value="all">All ({cells.length})</option>
              <option value="has_down">Has Down</option>
              <option value="has_missing">Has Missing</option>
              <option value="decommissioned">Decommissioned</option>
              <option value="sleeping">Sleeping Suspect</option>
            </select>
          </label>

          <span className="font-mono text-xs text-noc-muted">
            Showing {filteredCells.length} / {cells.length} cells
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-4 text-xs font-medium text-noc-ink">
          <label className="inline-flex cursor-pointer items-center gap-1.5">
            <input
              type="checkbox"
              checked={showIncidents}
              onChange={(e) => setParams({ incidents: e.target.checked ? null : "0" })}
              className="rounded border-noc-border text-noc-accent focus:ring-noc-accent"
            />
            <span>Incident outlines</span>
          </label>

          <label
            className="inline-flex cursor-pointer items-center gap-1.5"
            title="Shows planned outage bands from /api/incidents (no separate /api/maintenance endpoint exists)"
          >
            <input
              type="checkbox"
              checked={showMaintenance}
              onChange={(e) => setParams({ maint: e.target.checked ? "1" : null })}
              className="rounded border-noc-border text-noc-accent focus:ring-noc-accent"
            />
            <span>Maintenance bands (planned incidents)</span>
          </label>
        </div>
      </div>

      <DataState
        loading={loading}
        error={error}
        empty={!loading && !error && filteredCells.length === 0}
        emptyTitle="No cells match the active filters"
        emptyDescription="Try clearing the site search, vendor filter, or status filter."
        onRetry={() => void load()}
      >
        {/* Network-wide 576-interval trend & vendor distribution */}
        <div className="space-y-3">
          <NetworkTrendChart
            title={`Concurrent down & missing cells across ${filteredCells.length} filtered cell(s) (${tz})`}
            insight={trendInsight}
            points={trendPoints}
          />

          <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-noc-border bg-noc-surface px-4 py-2 text-xs">
            <span className="font-medium text-noc-muted">Vendor distribution in view:</span>
            <div className="flex flex-wrap items-center gap-2 font-mono">
              {vendorStats.map(([vendor, count]) => (
                <Badge key={vendor} tone="blue">
                  {vendor}: {count}
                </Badge>
              ))}
            </div>
          </div>
        </div>

        <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_340px]">
          <Heatmap
            cells={filteredCells}
            timelineMap={timelineMap}
            incidents={incidents}
            showIncidents={showIncidents}
            showMaintenance={showMaintenance}
            selectedCellId={selectedCellId}
            onSelectCell={(cid) => setParams({ cell: cid })}
            tz={tz}
          />

          {/* Pinned Side Panel */}
          <aside
            aria-label="Selected cell details"
            className="rounded-lg border border-noc-border bg-noc-surface p-4"
          >
            {selectedCell && selectedDetails ? (
              <div className="space-y-4">
                <div className="flex items-start justify-between gap-2 border-b border-noc-border pb-3">
                  <div>
                    <h3 className="font-mono text-base font-semibold text-noc-ink">
                      {selectedCell.cell_id}
                    </h3>
                    <p className="mt-0.5 text-xs text-noc-muted">
                      Site {selectedCell.site_id} · {selectedCell.vendor} · {selectedCell.band_mhz} MHz
                    </p>
                  </div>
                  <button
                    type="button"
                    onClick={() => setParams({ cell: null })}
                    className="rounded border border-noc-border px-2 py-0.5 text-xs text-noc-muted hover:bg-noc-subtle"
                  >
                    Close
                  </button>
                </div>

                {selectedDetails.isDecommissioned && (
                  <Badge tone="amber" className="w-full justify-center">
                    decommissioned (expected silence)
                  </Badge>
                )}

                {selectedCell.is_sleeping && (
                  <Badge tone="red" className="w-full justify-center">
                    Sleeping-cell suspect
                  </Badge>
                )}

                <div className="grid grid-cols-4 gap-1.5 text-center font-mono text-xs">
                  <div className="rounded bg-[#ECFDF5] p-1.5 text-[#15803D]">
                    <div className="text-[10px]">U</div>
                    <div className="font-semibold">{selectedDetails.counts.U}</div>
                  </div>
                  <div className="rounded bg-[#FEF2F2] p-1.5 text-[#B91C1C]">
                    <div className="text-[10px]">D</div>
                    <div className="font-semibold">{selectedDetails.counts.D}</div>
                  </div>
                  <div className="rounded bg-[#F1F5F9] p-1.5 text-[#334155]">
                    <div className="text-[10px]">M</div>
                    <div className="font-semibold">{selectedDetails.counts.M}</div>
                  </div>
                  <div className="rounded bg-[#FFFBEB] p-1.5 text-[#B45309]">
                    <div className="text-[10px]">P</div>
                    <div className="font-semibold">{selectedDetails.counts.P}</div>
                  </div>
                </div>

                <div>
                  <div className="text-xs font-semibold text-noc-muted">
                    Down Runs ({selectedDetails.downRuns.length})
                  </div>
                  {selectedDetails.downRuns.length === 0 ? (
                    <p className="mt-1 text-xs text-noc-muted">No DOWN intervals.</p>
                  ) : (
                    <ul className="mt-1.5 space-y-1 font-mono text-[11px]">
                      {selectedDetails.downRuns.map((run) => (
                        <li
                          key={run.startIdx}
                          className="flex items-center justify-between rounded bg-noc-canvas px-2 py-1"
                        >
                          <span>{formatIntervalIndex(run.startIdx, tz)}</span>
                          <span className="text-noc-down">
                            {formatDuration(run.intervals * 5)} ({run.intervals})
                          </span>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>

                <div>
                  <div className="text-xs font-semibold text-noc-muted">
                    Linked Incidents ({selectedDetails.cellIncidents.length})
                  </div>
                  {selectedDetails.cellIncidents.length === 0 ? (
                    <p className="mt-1 text-xs text-noc-muted">None.</p>
                  ) : (
                    <ul className="mt-1.5 space-y-1 text-xs">
                      {selectedDetails.cellIncidents.map((inc) => (
                        <li key={inc.incident_id}>
                          <Link
                            href={`/incidents?site=${encodeURIComponent(inc.site_id)}`}
                            className="flex items-center justify-between rounded border border-noc-border px-2.5 py-1.5 hover:bg-noc-accent-tint"
                          >
                            <span className="font-mono font-semibold text-noc-accent">
                              {inc.incident_id}
                            </span>
                            <Badge tone={inc.classification === "PLANNED" ? "green" : "red"}>
                              {inc.classification}
                            </Badge>
                          </Link>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>

                <div>
                  <div className="text-xs font-semibold text-noc-muted">
                    Sibling Cells at {selectedCell.site_id}
                  </div>
                  <div className="mt-1.5 flex flex-wrap gap-1.5">
                    {selectedDetails.siblings.map((sib) => (
                      <button
                        key={sib.cell_id}
                        type="button"
                        onClick={() => setParams({ cell: sib.cell_id })}
                        className="rounded border border-noc-border bg-noc-canvas px-2 py-1 font-mono text-xs text-noc-ink hover:bg-noc-accent-tint hover:text-noc-accent"
                      >
                        {sib.cell_id}
                      </button>
                    ))}
                  </div>
                </div>

                <details className="border-t border-noc-border pt-2">
                  <summary className="cursor-pointer text-xs font-medium text-noc-muted">
                    Availability string (576 chars)
                  </summary>
                  <pre className="mt-2 max-h-28 overflow-auto break-all whitespace-pre-wrap rounded bg-noc-canvas p-2 font-mono text-[10px] text-noc-ink">
                    {selectedDetails.tl}
                  </pre>
                </details>
              </div>
            ) : (
              <div className="py-12 text-center text-xs text-noc-muted">
                Click any cell row on the timeline heatmap to inspect its availability string, down runs, incidents, and site siblings.
              </div>
            )}
          </aside>
        </div>
      </DataState>
    </div>
  );
}

export default function TimelinePage() {
  return (
    <Suspense fallback={<DataState loading error={null} empty={false}>{null}</DataState>}>
      <TimelineView />
    </Suspense>
  );
}
