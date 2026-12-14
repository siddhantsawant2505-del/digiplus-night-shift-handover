"use client";

import { useEffect, useMemo, useRef, useState, type MouseEvent } from "react";
import {
  formatIntervalIndex,
  GRID_START_UTC_MS,
  INTERVAL_MINUTES,
  TOTAL_INTERVALS,
  tsToIntervalIndex,
} from "@/lib/time";
import type { CellRecord, IncidentRecord, TimezoneMode } from "@/lib/types";

const COL_WIDTH = 2.5;
const ROW_HEIGHT = 5;
const ROW_STRIDE = 6;
const SITE_GAP = 4;
const CANVAS_WIDTH = TOTAL_INTERVALS * COL_WIDTH; // 1440px

const STATE_COLOR: Record<string, string> = {
  U: "#15803D",
  D: "#B91C1C",
  M: "#94A3B8",
  P: "#D97706",
};

const STATE_LABEL: Record<string, string> = {
  U: "U — Up (Full availability)",
  D: "D — Down (avail_sec = 0)",
  M: "M — Missing interval (not Down)",
  P: "P — Partial availability",
};

interface RowLayout {
  cell: CellRecord;
  timeline: string;
  y: number;
  decommIdx: number | null;
}

interface SiteGroupLayout {
  siteId: string;
  y: number;
  height: number;
}

interface HoverInfo {
  x: number;
  y: number;
  cell: CellRecord;
  col: number;
  stateChar: string;
  decommissionedStop: boolean;
}

export interface HeatmapProps {
  cells: CellRecord[];
  timelineMap: Record<string, string>;
  incidents: IncidentRecord[];
  showIncidents: boolean;
  showMaintenance: boolean;
  selectedCellId: string | null;
  onSelectCell: (cellId: string) => void;
  tz: TimezoneMode;
}

function findDecommStopIndex(cell: CellRecord, timeline: string): number | null {
  const isDecomm =
    cell.status.toLowerCase() === "decommissioned" || cell.decommissioned_at !== null;
  if (!isDecomm) return null;
  if (cell.decommissioned_at) {
    const idx = tsToIntervalIndex(cell.decommissioned_at);
    if (idx >= 0 && idx < TOTAL_INTERVALS) return idx;
  }
  for (let i = timeline.length - 1; i >= 0; i--) {
    if (timeline[i] !== "M") {
      return Math.min(i + 1, TOTAL_INTERVALS - 1);
    }
  }
  return 0;
}

export function Heatmap({
  cells,
  timelineMap,
  incidents,
  showIncidents,
  showMaintenance,
  selectedCellId,
  onSelectCell,
  tz,
}: HeatmapProps) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const containerRef = useRef<HTMLDivElement | null>(null);
  const [hover, setHover] = useState<HoverInfo | null>(null);

  const { rows, siteGroups, totalHeight, rowByCellId } = useMemo(() => {
    const grouped = new Map<string, CellRecord[]>();
    const sorted = [...cells].sort((a, b) =>
      a.site_id !== b.site_id
        ? a.site_id.localeCompare(b.site_id)
        : a.cell_id.localeCompare(b.cell_id)
    );
    for (const c of sorted) {
      const list = grouped.get(c.site_id) ?? [];
      list.push(c);
      grouped.set(c.site_id, list);
    }

    const rowLayouts: RowLayout[] = [];
    const groups: SiteGroupLayout[] = [];
    const lookup = new Map<string, RowLayout>();
    let y = 2;

    for (const [siteId, siteCells] of grouped) {
      const groupStart = y;
      for (const cell of siteCells) {
        const tl = timelineMap[cell.cell_id] ?? "";
        const item: RowLayout = {
          cell,
          timeline: tl,
          y,
          decommIdx: findDecommStopIndex(cell, tl),
        };
        rowLayouts.push(item);
        lookup.set(cell.cell_id, item);
        y += ROW_STRIDE;
      }
      groups.push({
        siteId,
        y: groupStart,
        height: Math.max(ROW_HEIGHT, y - groupStart - 1),
      });
      y += SITE_GAP;
    }

    return {
      rows: rowLayouts,
      siteGroups: groups,
      totalHeight: Math.max(120, y + 4),
      rowByCellId: lookup,
    };
  }, [cells, timelineMap]);

  // Precompute time ticks every 2 hours (24 intervals) + midnight boundaries in active TZ.
  const axisTicks = useMemo(() => {
    const ticks: { col: number; label: string; isDayBoundary: boolean }[] = [];
    const istOffsetMs = tz === "IST" ? 330 * 60 * 1000 : 0;
    for (let col = 0; col < TOTAL_INTERVALS; col += 24) {
      const utcMs = GRID_START_UTC_MS + col * INTERVAL_MINUTES * 60 * 1000;
      const shifted = new Date(utcMs + istOffsetMs);
      const hr = String(shifted.getUTCHours()).padStart(2, "0");
      const min = String(shifted.getUTCMinutes()).padStart(2, "0");
      const isDayBoundary = col === 0 || col === 288;
      ticks.push({
        col,
        label: `${hr}:${min}`,
        isDayBoundary,
      });
    }
    return ticks;
  }, [tz]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const dpr = typeof window !== "undefined" ? window.devicePixelRatio || 1 : 1;
    canvas.width = Math.round(CANVAS_WIDTH * dpr);
    canvas.height = Math.round(totalHeight * dpr);

    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

    // Clear background
    ctx.fillStyle = "#F6F7F9";
    ctx.fillRect(0, 0, CANVAS_WIDTH, totalHeight);

    // Optional planned maintenance bands from available PLANNED incidents
    if (showMaintenance) {
      ctx.fillStyle = "rgba(30, 64, 175, 0.12)";
      for (const inc of incidents) {
        if (inc.classification !== "PLANNED") continue;
        const startCol = Math.max(0, tsToIntervalIndex(inc.start));
        const endCol = Math.min(TOTAL_INTERVALS, tsToIntervalIndex(inc.end));
        if (endCol <= startCol) continue;
        for (const cid of inc.cell_ids) {
          const row = rowByCellId.get(cid);
          if (!row) continue;
          ctx.fillRect(
            startCol * COL_WIDTH,
            row.y - 1,
            (endCol - startCol) * COL_WIDTH,
            ROW_HEIGHT + 2
          );
        }
      }
    }

    // Draw run-length encoded cell bars
    for (const row of rows) {
      const tl = row.timeline;
      if (!tl) continue;
      let runChar = tl[0];
      let runStart = 0;

      for (let i = 1; i <= tl.length; i++) {
        const ch = i < tl.length ? tl[i] : "";
        if (ch !== runChar) {
          ctx.fillStyle = STATE_COLOR[runChar] ?? STATE_COLOR.M;
          ctx.fillRect(runStart * COL_WIDTH, row.y, (i - runStart) * COL_WIDTH, ROW_HEIGHT);
          runChar = ch;
          runStart = i;
        }
      }

      // Decommissioned stop marker
      if (row.decommIdx !== null) {
        const mx = row.decommIdx * COL_WIDTH;
        ctx.fillStyle = "#141923";
        ctx.fillRect(mx, row.y - 1, 1.5, ROW_HEIGHT + 2);
      }
    }

    // Selected cell subtle highlight border
    if (selectedCellId) {
      const sel = rowByCellId.get(selectedCellId);
      if (sel) {
        ctx.strokeStyle = "#1E40AF";
        ctx.lineWidth = 1.5;
        ctx.strokeRect(0.5, sel.y - 0.5, CANVAS_WIDTH - 1, ROW_HEIGHT + 1);
      }
    }

    // Optional incident span outlines
    if (showIncidents) {
      ctx.strokeStyle = "rgba(20, 25, 35, 0.55)";
      ctx.lineWidth = 1;
      for (const inc of incidents) {
        const startCol = Math.max(0, tsToIntervalIndex(inc.start));
        const endCol = Math.min(TOTAL_INTERVALS, tsToIntervalIndex(inc.end));
        if (endCol <= startCol) continue;
        for (const cid of inc.cell_ids) {
          const row = rowByCellId.get(cid);
          if (!row) continue;
          ctx.strokeRect(
            startCol * COL_WIDTH + 0.5,
            row.y + 0.5,
            Math.max(2, (endCol - startCol) * COL_WIDTH - 1),
            ROW_HEIGHT - 1
          );
        }
      }
    }

    // UTC Day 2 vertical boundary line (interval 288 = 2026-12-08T00:00Z)
    const day2X = 288 * COL_WIDTH;
    ctx.fillStyle = "rgba(20, 25, 35, 0.45)";
    ctx.fillRect(day2X, 0, 1.5, totalHeight);
  }, [rows, totalHeight, incidents, showIncidents, showMaintenance, selectedCellId, rowByCellId]);

  function locatePointer(e: MouseEvent<HTMLCanvasElement>): HoverInfo | null {
    const canvas = canvasRef.current;
    if (!canvas) return null;
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;
    const col = Math.floor(x / COL_WIDTH);
    if (col < 0 || col >= TOTAL_INTERVALS) return null;

    // Binary search rows by y coordinate
    let lo = 0;
    let hi = rows.length - 1;
    let matched: RowLayout | null = null;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const r = rows[mid];
      if (y < r.y) {
        hi = mid - 1;
      } else if (y > r.y + ROW_HEIGHT) {
        lo = mid + 1;
      } else {
        matched = r;
        break;
      }
    }
    if (!matched) return null;

    const stateChar = matched.timeline[col] ?? "M";
    const decommissionedStop =
      matched.decommIdx !== null && col >= matched.decommIdx;

    return {
      x: e.clientX,
      y: e.clientY,
      cell: matched.cell,
      col,
      stateChar,
      decommissionedStop,
    };
  }

  return (
    <div className="relative rounded-lg border border-noc-border bg-noc-surface">
      <div
        ref={containerRef}
        className="max-h-[640px] overflow-auto"
        aria-label="48-hour cell availability heatmap"
      >
        <div className="inline-flex min-w-full flex-col">
          {/* Sticky Top Time Axis */}
          <div className="sticky top-0 z-20 flex border-b border-noc-border bg-noc-subtle">
            <div className="sticky left-0 z-30 w-[124px] shrink-0 border-r border-noc-border bg-noc-subtle px-2.5 py-1.5 text-[11px] font-semibold text-noc-muted">
              Site (3 cells)
            </div>
            <div
              className="relative h-7 shrink-0 bg-noc-subtle"
              style={{ width: `${CANVAS_WIDTH}px` }}
            >
              {axisTicks
                .filter((tick) => tick.col !== 288 && tick.col !== 312)
                .map((tick) => (
                  <div
                    key={tick.col}
                    className="absolute top-0 bottom-0 border-l border-noc-border pl-1 text-[10px] font-mono leading-7 text-noc-muted"
                    style={{ left: `${tick.col * COL_WIDTH}px` }}
                  >
                    {tick.label}
                  </div>
                ))}
              <div
                className="absolute top-0 bottom-0 border-l-2 border-noc-ink bg-noc-subtle/95 px-1.5 text-[10px] font-mono font-semibold leading-7 text-noc-ink whitespace-nowrap"
                style={{ left: `${288 * COL_WIDTH}px` }}
              >
                08 Dec 00:00Z
              </div>
            </div>
          </div>

          {/* Sticky Left Label Column + Main Canvas */}
          <div className="flex">
            <div
              className="sticky left-0 z-10 w-[124px] shrink-0 border-r border-noc-border bg-noc-surface select-none"
              style={{ height: `${totalHeight}px` }}
            >
              {siteGroups.map((grp) => {
                const isSelectedSite =
                  selectedCellId !== null && selectedCellId.startsWith(`${grp.siteId}-`);
                return (
                  <div
                    key={grp.siteId}
                    className={`absolute left-0 right-0 flex items-center px-2.5 font-mono text-[11px] leading-none ${
                      isSelectedSite
                        ? "bg-noc-accent-tint font-semibold text-noc-accent"
                        : "text-noc-muted"
                    }`}
                    style={{ top: `${grp.y}px`, height: `${grp.height}px` }}
                  >
                    {grp.siteId}
                  </div>
                );
              })}
            </div>

            <canvas
              ref={canvasRef}
              onMouseMove={(e) => setHover(locatePointer(e))}
              onMouseLeave={() => setHover(null)}
              onClick={(e) => {
                const hit = locatePointer(e);
                if (hit) onSelectCell(hit.cell.cell_id);
              }}
              className="block shrink-0 cursor-crosshair"
              style={{ width: `${CANVAS_WIDTH}px`, height: `${totalHeight}px` }}
            />
          </div>
        </div>
      </div>

      {/* Floating Hover Tooltip */}
      {hover && (
        <div
          role="tooltip"
          className="pointer-events-none fixed z-50 w-64 rounded-md border border-noc-border bg-noc-ink px-3 py-2 text-xs text-white shadow-lg"
          style={{
            left: Math.min(hover.x + 14, (typeof window !== "undefined" ? window.innerWidth : 1200) - 270),
            top: Math.max(12, hover.y - 88),
          }}
        >
          <div className="flex items-center justify-between font-mono font-semibold">
            <span>{hover.cell.cell_id}</span>
            <span>{hover.cell.vendor} · {hover.cell.band_mhz} MHz</span>
          </div>
          <div className="mt-1 text-[11px] text-slate-300">
            Site {hover.cell.site_id} · {formatIntervalIndex(hover.col, tz)}
          </div>
          <div className="mt-1 font-medium text-white">
            {STATE_LABEL[hover.stateChar] ?? hover.stateChar}
          </div>
          {hover.decommissionedStop && (
            <div className="mt-1 text-[11px] text-amber-300">
              decommissioned (expected silence)
            </div>
          )}
        </div>
      )}
    </div>
  );
}
