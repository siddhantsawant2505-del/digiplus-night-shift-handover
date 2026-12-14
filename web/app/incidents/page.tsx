"use client";

import { Fragment, Suspense, useCallback, useEffect, useMemo, useState } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { Badge } from "@/components/Badge";
import { DataState } from "@/components/DataState";
import { Table } from "@/components/Table";
import { apiFetch } from "@/lib/api";
import { formatDuration, formatTimestamp } from "@/lib/time";
import { useTimezone } from "@/lib/tz";
import type { IncidentRecord, IncidentsResponse } from "@/lib/types";

function IncidentsView() {
  const router = useRouter();
  const pathname = usePathname();
  const searchParams = useSearchParams();
  const { tz } = useTimezone();

  const classificationFilter = searchParams.get("classification") ?? "ALL";
  const siteFilter = searchParams.get("site") ?? "";

  const [incidents, setIncidents] = useState<IncidentRecord[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [expandedIds, setExpandedIds] = useState<Set<string>>(() => new Set());

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await apiFetch<IncidentsResponse>("/api/incidents?limit=1000");
      setIncidents(res.incidents);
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
    for (const inc of incidents) {
      if (inc.classification === "PLANNED") planned++;
      else unplanned++;
    }
    return { total: incidents.length, planned, unplanned };
  }, [incidents]);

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
          <h2 className="text-lg font-semibold text-noc-ink">Outage Incidents</h2>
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

      {/* Summary strip */}
      <div className="grid grid-cols-3 gap-3">
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Total Incidents</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-ink">
            {counts.total}
          </div>
        </div>
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Unplanned Outages</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-down">
            {counts.unplanned}
          </div>
        </div>
        <div className="rounded-lg border border-noc-border bg-noc-surface px-4 py-3">
          <div className="text-xs font-medium text-noc-muted">Planned Maintenance</div>
          <div className="mt-1 text-2xl font-semibold tabular-nums text-noc-up">
            {counts.planned}
          </div>
        </div>
      </div>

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
