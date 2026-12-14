"use client";

import { useState } from "react";

export interface StackedBucket {
  label: string;
  sublabel?: string;
  primary: number; // e.g. UNPLANNED or Down
  secondary: number; // e.g. PLANNED or Missing
  isBoundary?: boolean;
}

export function StackedColumnChart({
  title,
  insight,
  buckets,
  primaryLabel,
  secondaryLabel,
  primaryColor = "#B91C1C",
  secondaryColor = "#15803D",
  unit = "",
}: {
  title: string;
  insight: string;
  buckets: StackedBucket[];
  primaryLabel: string;
  secondaryLabel: string;
  primaryColor?: string;
  secondaryColor?: string;
  unit?: string;
}) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const maxTotal = Math.max(1, ...buckets.map((b) => b.primary + b.secondary));
  const width = 640;
  const height = 160;
  const padL = 32;
  const padR = 12;
  const padT = 12;
  const padB = 24;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;
  const colW = plotW / Math.max(1, buckets.length);
  const hovered = hoverIdx !== null ? buckets[hoverIdx] ?? null : null;

  return (
    <div className="rounded-lg border border-noc-border bg-noc-surface p-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h3 className="text-sm font-semibold text-noc-ink">{insight}</h3>
          <p className="text-xs text-noc-muted">{title}</p>
        </div>
        <div className="flex items-center gap-3 text-xs text-noc-muted">
          <span className="inline-flex items-center gap-1.5">
            <span
              className="inline-block h-2.5 w-2.5 rounded-sm"
              style={{ backgroundColor: primaryColor }}
            />
            {primaryLabel}
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span
              className="inline-block h-2.5 w-2.5 rounded-sm"
              style={{ backgroundColor: secondaryColor }}
            />
            {secondaryLabel}
          </span>
        </div>
      </div>

      <div className="relative mt-3">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="h-44 w-full overflow-visible"
          role="img"
          aria-label={insight}
        >
          {/* Y-axis gridlines: 0, mid, max */}
          {[0, 0.5, 1].map((frac) => {
            const y = padT + plotH * (1 - frac);
            const val = Math.round(maxTotal * frac);
            return (
              <g key={frac}>
                <line
                  x1={padL}
                  y1={y}
                  x2={width - padR}
                  y2={y}
                  stroke="#E5E7EB"
                  strokeDasharray={frac === 0 ? undefined : "2 2"}
                />
                <text
                  x={padL - 5}
                  y={y + 3}
                  textAnchor="end"
                  className="fill-[#4B5565] font-mono text-[9px]"
                >
                  {val}
                </text>
              </g>
            );
          })}

          {buckets.map((b, idx) => {
            const x = padL + idx * colW + 1;
            const barW = Math.max(2, colW - 2);
            const pH = (b.primary / maxTotal) * plotH;
            const sH = (b.secondary / maxTotal) * plotH;
            const pY = padT + plotH - pH;
            const sY = pY - sH;
            const active = hoverIdx === idx;
            return (
              <g
                key={`${b.label}-${idx}`}
                onMouseEnter={() => setHoverIdx(idx)}
                onMouseLeave={() => setHoverIdx(null)}
                className="cursor-pointer"
              >
                {b.isBoundary && (
                  <line
                    x1={x - 1}
                    y1={padT}
                    x2={x - 1}
                    y2={padT + plotH}
                    stroke="#141923"
                    strokeOpacity={0.35}
                    strokeWidth={1}
                  />
                )}
                <rect
                  x={x}
                  y={padT}
                  width={barW}
                  height={plotH}
                  fill={active ? "#EFF6FF" : "transparent"}
                />
                {b.primary > 0 && (
                  <rect
                    x={x}
                    y={pY}
                    width={barW}
                    height={Math.max(1.5, pH)}
                    fill={primaryColor}
                    rx={1}
                  />
                )}
                {b.secondary > 0 && (
                  <rect
                    x={x}
                    y={sY}
                    width={barW}
                    height={Math.max(1.5, sH)}
                    fill={secondaryColor}
                    rx={1}
                  />
                )}
                {idx % Math.max(1, Math.floor(buckets.length / 8)) === 0 && (
                  <text
                    x={x + barW / 2}
                    y={height - 6}
                    textAnchor="middle"
                    className="fill-[#4B5565] font-mono text-[9px]"
                  >
                    {b.label}
                  </text>
                )}
              </g>
            );
          })}
        </svg>

        <div className="mt-1 flex items-center justify-between text-[11px] font-mono text-noc-muted">
          <span>
            {hovered
              ? `${hovered.sublabel ?? hovered.label}: ${hovered.primary}${unit} ${primaryLabel} · ${hovered.secondary}${unit} ${secondaryLabel}`
              : "Hover bars to inspect hourly counts"}
          </span>
          <span>Peak: {maxTotal}{unit}</span>
        </div>
      </div>
    </div>
  );
}

export interface RankedBarItem {
  id: string;
  label: string;
  value: number;
  displayValue: string;
  color: string;
  meta?: string;
}

export function HorizontalRankedChart({
  title,
  insight,
  items,
  onSelectItem,
}: {
  title: string;
  insight: string;
  items: RankedBarItem[];
  onSelectItem?: (id: string) => void;
}) {
  const maxVal = Math.max(1, ...items.map((item) => item.value));

  return (
    <div className="rounded-lg border border-noc-border bg-noc-surface p-4">
      <div>
        <h3 className="text-sm font-semibold text-noc-ink">{insight}</h3>
        <p className="text-xs text-noc-muted">{title}</p>
      </div>

      {items.length === 0 ? (
        <p className="mt-6 text-center text-xs text-noc-muted">No items to plot.</p>
      ) : (
        <div className="mt-3 space-y-2">
          {items.map((item) => {
            const pct = Math.max(2, (item.value / maxVal) * 100);
            const interactive = Boolean(onSelectItem);
            return (
              <div
                key={item.id}
                onClick={interactive ? () => onSelectItem?.(item.id) : undefined}
                className={`group flex items-center gap-3 rounded px-1.5 py-1 text-xs ${
                  interactive ? "cursor-pointer hover:bg-noc-canvas" : ""
                }`}
              >
                <span className="w-20 shrink-0 font-mono font-semibold text-noc-ink">
                  {item.label}
                </span>
                <div className="relative h-4 flex-1 rounded bg-noc-subtle">
                  <div
                    className="h-4 rounded transition-all"
                    style={{ width: `${pct}%`, backgroundColor: item.color }}
                  />
                </div>
                <span className="w-36 shrink-0 whitespace-nowrap text-right font-mono tabular-nums text-noc-ink">
                  {item.displayValue}
                </span>
                {item.meta && (
                  <span className="hidden w-20 shrink-0 text-right font-mono text-[11px] text-noc-muted xl:inline">
                    {item.meta}
                  </span>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export interface TrendPoint {
  index: number;
  label: string;
  down: number;
  missing: number;
}

export function NetworkTrendChart({
  title,
  insight,
  points,
  boundaryIndex = 288,
}: {
  title: string;
  insight: string;
  points: TrendPoint[];
  boundaryIndex?: number;
}) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const maxY = Math.max(1, ...points.map((p) => Math.max(p.down, p.missing)));
  const width = 960;
  const height = 140;
  const padL = 34;
  const padR = 12;
  const padT = 10;
  const padB = 22;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;

  const toX = (i: number) =>
    padL + (i / Math.max(1, points.length - 1)) * plotW;
  const toY = (val: number) => padT + plotH - (val / maxY) * plotH;

  const downPath = points
    .map((p, i) => `${i === 0 ? "M" : "L"}${toX(i).toFixed(1)},${toY(p.down).toFixed(1)}`)
    .join(" ");
  const missingPath = points
    .map((p, i) => `${i === 0 ? "M" : "L"}${toX(i).toFixed(1)},${toY(p.missing).toFixed(1)}`)
    .join(" ");

  const downArea =
    points.length > 0
      ? `${downPath} L${toX(points.length - 1).toFixed(1)},${(padT + plotH).toFixed(1)} L${padL},${(padT + plotH).toFixed(1)} Z`
      : "";

  const hovered = hoverIdx !== null ? points[hoverIdx] ?? null : null;
  const boundaryX =
    boundaryIndex >= 0 && boundaryIndex < points.length ? toX(boundaryIndex) : null;

  return (
    <div className="rounded-lg border border-noc-border bg-noc-surface p-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h3 className="text-sm font-semibold text-noc-ink">{insight}</h3>
          <p className="text-xs text-noc-muted">{title}</p>
        </div>
        <div className="flex items-center gap-4 text-xs text-noc-muted">
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block h-2.5 w-2.5 rounded-sm bg-[#B91C1C]" />
            Down cells (D)
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="inline-block h-2.5 w-2.5 rounded-sm bg-[#64748B]" />
            Missing cells (M)
          </span>
        </div>
      </div>

      <div className="mt-2">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="h-36 w-full"
          role="img"
          aria-label={insight}
          onMouseMove={(e) => {
            const rect = e.currentTarget.getBoundingClientRect();
            const relX = ((e.clientX - rect.left) / rect.width) * width;
            const frac = Math.min(1, Math.max(0, (relX - padL) / plotW));
            setHoverIdx(Math.round(frac * (points.length - 1)));
          }}
          onMouseLeave={() => setHoverIdx(null)}
        >
          {[0, 0.5, 1].map((frac) => {
            const y = padT + plotH * (1 - frac);
            return (
              <g key={frac}>
                <line
                  x1={padL}
                  y1={y}
                  x2={width - padR}
                  y2={y}
                  stroke="#E5E7EB"
                  strokeDasharray={frac === 0 ? undefined : "2 2"}
                />
                <text
                  x={padL - 5}
                  y={y + 3}
                  textAnchor="end"
                  className="fill-[#4B5565] font-mono text-[10px]"
                >
                  {Math.round(maxY * frac)}
                </text>
              </g>
            );
          })}

          {boundaryX !== null && (
            <line
              x1={boundaryX}
              y1={padT}
              x2={boundaryX}
              y2={padT + plotH}
              stroke="#141923"
              strokeOpacity={0.35}
              strokeDasharray="3 3"
            />
          )}

          {downArea && <path d={downArea} fill="rgba(185, 28, 28, 0.14)" />}
          {missingPath && (
            <path d={missingPath} fill="none" stroke="#64748B" strokeWidth={1.3} />
          )}
          {downPath && (
            <path d={downPath} fill="none" stroke="#B91C1C" strokeWidth={1.75} />
          )}

          {hoverIdx !== null && points[hoverIdx] && (
            <g>
              <line
                x1={toX(hoverIdx)}
                y1={padT}
                x2={toX(hoverIdx)}
                y2={padT + plotH}
                stroke="#1E40AF"
                strokeWidth={1}
              />
              <circle
                cx={toX(hoverIdx)}
                cy={toY(points[hoverIdx].down)}
                r={3.5}
                fill="#B91C1C"
              />
              <circle
                cx={toX(hoverIdx)}
                cy={toY(points[hoverIdx].missing)}
                r={3}
                fill="#64748B"
              />
            </g>
          )}

          {points.length > 0 &&
            [0, 144, 288, 432, points.length - 1]
              .filter((idx) => idx < points.length)
              .map((idx) => (
                <text
                  key={idx}
                  x={toX(idx)}
                  y={height - 5}
                  textAnchor={idx === 0 ? "start" : idx === points.length - 1 ? "end" : "middle"}
                  className="fill-[#4B5565] font-mono text-[10px]"
                >
                  {points[idx].label}
                </text>
              ))}
        </svg>

        <div className="mt-1 flex items-center justify-between font-mono text-[11px] text-noc-muted">
          <span>
            {hovered
              ? `${hovered.label}: ${hovered.down} down cell(s) · ${hovered.missing} missing cell(s)`
              : "Hover across the 48h timeline to inspect concurrent down & missing cells per 5-min slot"}
          </span>
          <span>Max concurrent: {maxY}</span>
        </div>
      </div>
    </div>
  );
}
