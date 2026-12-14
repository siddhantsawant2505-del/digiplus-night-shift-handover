"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { Badge } from "@/components/Badge";
import { HorizontalRankedChart, type RankedBarItem } from "@/components/Charts";
import { DataState } from "@/components/DataState";
import { Table } from "@/components/Table";
import { apiFetch } from "@/lib/api";
import type {
  BenchmarkRecord,
  BenchmarkResponse,
  EvaluationResponse,
  TrafficResponse,
} from "@/lib/types";

interface EvalCardMeta {
  key: "A1" | "A2" | "A3" | "A4" | "A5" | "A6" | "A7";
  title: string;
  formula: string;
}

const EVAL_CARDS: EvalCardMeta[] = [
  {
    key: "A1",
    title: "Clean Readings",
    formula: "Unique (cell_id, ts) readings kept after max ingest_seq deduplication.",
  },
  {
    key: "A2",
    title: "Total Traffic (GB)",
    formula: "Sum of per-cell counter-reset-safe downlink bytes divided by 1e9, rounded to 2 decimals.",
  },
  {
    key: "A3",
    title: "Unplanned Incidents",
    formula: "Count of consolidated site outage incidents not fully inside an IST maintenance window.",
  },
  {
    key: "A4",
    title: "Mean PRB Utilization (%)",
    formula: "Mean prb_util across non-empty readings after CHARLIE (0–1 -> %) normalisation.",
  },
  {
    key: "A5",
    title: "Sleeping Cells",
    formula: "Active Day 2 zero-traffic cells with active Day 1 baseline and active site siblings.",
  },
  {
    key: "A6",
    title: "Change-Request Traffic (GB)",
    formula: "Re-evaluated total traffic GB after applying late-row ingestion changes.",
  },
  {
    key: "A7",
    title: "Change-Request Unplanned Incidents",
    formula: "Re-evaluated unplanned incident count after late rows and 3-interval threshold.",
  },
];

export default function EvaluationPage() {
  const [evaluation, setEvaluation] = useState<EvaluationResponse | null>(null);
  const [benchmark, setBenchmark] = useState<BenchmarkRecord[]>([]);
  const [traffic, setTraffic] = useState<Record<string, number>>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [evalRes, benchRes, trafficRes] = await Promise.all([
        apiFetch<EvaluationResponse>("/api/evaluation"),
        apiFetch<BenchmarkResponse>("/api/benchmark"),
        apiFetch<TrafficResponse>("/api/traffic?limit=500"),
      ]);
      setEvaluation(evalRes);
      setBenchmark(benchRes.benchmark);
      setTraffic(trafficRes.traffic_per_cell);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load evaluation data");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const { topTrafficBars, benchmarkBars } = useMemo(() => {
    const topCells: RankedBarItem[] = Object.entries(traffic)
      .sort((a, b) => b[1] - a[1])
      .slice(0, 8)
      .map(([cid, bytes]) => ({
        id: cid,
        label: cid,
        value: bytes / 1e9,
        displayValue: `${(bytes / 1e9).toFixed(2)} GB`,
        color: "#1E40AF",
      }));

    const benchItems: RankedBarItem[] = benchmark.map((rec) => ({
      id: String(rec.workers),
      label: `${rec.workers} worker${rec.workers === 1 ? "" : "s"}`,
      value: rec.rows_per_sec,
      displayValue: `${rec.rows_per_sec.toLocaleString(undefined, { maximumFractionDigits: 0 })} rows/s`,
      color: rec.workers === 1 ? "#4B5565" : "#15803D",
      meta: `${rec.seconds.toFixed(2)}s`,
    }));

    return { topTrafficBars: topCells, benchmarkBars: benchItems };
  }, [traffic, benchmark]);

  const sleepingChips =
    evaluation?.A5 && evaluation.A5.trim().length > 0
      ? evaluation.A5.split(",").map((s) => s.trim()).filter(Boolean)
      : [];

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-lg font-semibold text-noc-ink">Handover Evaluation (A1–A7)</h2>
        <p className="text-xs text-noc-muted">
          Pipeline verification metrics read directly from evaluation.json and evaluation_baseline.json.
        </p>
      </div>

      <DataState
        loading={loading}
        error={error}
        empty={!loading && !error && evaluation === null}
        emptyTitle="Evaluation summary unavailable"
        onRetry={() => void load()}
      >
        {evaluation && (
          <>
            {/* Cards A1..A7 */}
            <div className="grid gap-3 md:grid-cols-2 lg:grid-cols-4">
              {EVAL_CARDS.map((card) => {
                const rawVal = evaluation[card.key];
                const isPending = rawVal === "PENDING";
                return (
                  <div
                    key={card.key}
                    className={`rounded-lg border border-noc-border bg-noc-surface p-4 flex flex-col justify-between ${
                      card.key === "A5" ? "md:col-span-2" : ""
                    }`}
                  >
                    <div>
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono text-xs font-semibold text-noc-accent">
                          {card.key}
                        </span>
                        <span className="text-xs font-medium text-noc-muted">{card.title}</span>
                      </div>

                      <div className="mt-3">
                        {card.key === "A5" ? (
                          sleepingChips.length > 0 ? (
                            <div className="flex flex-wrap gap-1.5">
                              {sleepingChips.map((cid) => (
                                <Badge key={cid} tone="red" className="font-mono">
                                  {cid}
                                </Badge>
                              ))}
                            </div>
                          ) : (
                            <span className="font-mono text-sm text-noc-muted">None</span>
                          )
                        ) : isPending ? (
                          <Badge tone="amber">PENDING</Badge>
                        ) : (
                          <div className="text-2xl font-semibold tabular-nums font-mono text-noc-ink">
                            {typeof rawVal === "number"
                              ? card.key === "A2" || card.key === "A4" || card.key === "A6"
                                ? rawVal.toLocaleString(undefined, {
                                    minimumFractionDigits: 2,
                                    maximumFractionDigits: 2,
                                  })
                                : rawVal.toLocaleString()
                              : String(rawVal)}
                            {card.key === "A4" ? "%" : card.key === "A2" || card.key === "A6" ? " GB" : ""}
                          </div>
                        )}
                      </div>
                    </div>

                    <p className="mt-3 text-[11px] leading-snug text-noc-muted">{card.formula}</p>
                  </div>
                );
              })}
            </div>

            {/* Baseline vs Change-Request Comparison */}
            <section className="rounded-lg border border-noc-border bg-noc-surface p-4">
              <h3 className="text-sm font-semibold text-noc-ink">
                Baseline vs Change-Request Comparison
              </h3>
              <p className="mt-0.5 text-xs text-noc-muted">
                Side-by-side comparison of baseline snapshot (A2, A3) against post-change metrics (A6, A7).
              </p>

              <div className="mt-3 grid gap-3 md:grid-cols-2">
                <div className="rounded-md border border-noc-border bg-noc-canvas p-3">
                  <div className="text-xs font-semibold text-noc-muted">
                    Total Traffic GB (after late rows): A2 vs A6
                  </div>
                  <div className="mt-2 flex items-center justify-between font-mono text-sm">
                    <div>
                      <div className="text-[11px] text-noc-muted">Baseline (A2)</div>
                      <div className="font-semibold tabular-nums">
                        {(evaluation.baseline?.A2 ?? evaluation.A2).toLocaleString(undefined, {
                          minimumFractionDigits: 2,
                          maximumFractionDigits: 2,
                        })}{" "}
                        GB
                      </div>
                    </div>
                    <span className="text-noc-muted">vs</span>
                    <div className="text-right">
                      <div className="text-[11px] text-noc-muted">Change Request (A6)</div>
                      <div>
                        {evaluation.A6 === "PENDING" ? (
                          <Badge tone="amber">PENDING</Badge>
                        ) : (
                          <span className="font-semibold tabular-nums">
                            {evaluation.A6.toFixed(2)} GB
                          </span>
                        )}
                      </div>
                    </div>
                  </div>
                </div>

                <div className="rounded-md border border-noc-border bg-noc-canvas p-3">
                  <div className="text-xs font-semibold text-noc-muted">
                    Unplanned Incidents (after late rows &amp; 3-interval rule): A3 vs A7
                  </div>
                  <div className="mt-2 flex items-center justify-between font-mono text-sm">
                    <div>
                      <div className="text-[11px] text-noc-muted">Baseline (A3)</div>
                      <div className="font-semibold tabular-nums">
                        {evaluation.baseline?.A3 ?? evaluation.A3}
                      </div>
                    </div>
                    <span className="text-noc-muted">vs</span>
                    <div className="text-right">
                      <div className="text-[11px] text-noc-muted">Change Request (A7)</div>
                      <div>
                        {evaluation.A7 === "PENDING" ? (
                          <Badge tone="amber">PENDING</Badge>
                        ) : (
                          <span className="font-semibold tabular-nums">{evaluation.A7}</span>
                        )}
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            </section>
          </>
        )}

        {/* Graphs: Top Traffic Cells & Worker Throughput */}
        <div className="grid gap-4 lg:grid-cols-2">
          <HorizontalRankedChart
            title="Highest-volume cells across the 48h handover window (/api/traffic)"
            insight={
              topTrafficBars[0]
                ? `Top cell ${topTrafficBars[0].label} carried ${topTrafficBars[0].displayValue}`
                : "Top Cells by Traffic (GB)"
            }
            items={topTrafficBars}
          />
          <HorizontalRankedChart
            title="Measured pipeline throughput for 278,313 raw rows (/api/benchmark)"
            insight="Streaming worker throughput comparison (1 vs 4 workers)"
            items={benchmarkBars}
          />
        </div>

        {/* Benchmark Panel */}
        <section className="space-y-2">
          <div>
            <h3 className="text-sm font-semibold text-noc-ink">
              Streaming Pipeline Benchmark (1 vs 4 Workers)
            </h3>
            <p className="text-xs text-noc-muted">
              Real measured wall-clock throughput from data/output/benchmark.json.
            </p>
          </div>

          {benchmark.length === 0 ? (
            <div className="rounded-lg border border-noc-border bg-noc-surface p-4 text-xs text-noc-muted">
              No benchmark records found.
            </div>
          ) : (
            <Table
              caption="1 vs 4 worker pipeline benchmark"
              columns={[
                { key: "workers", label: "Workers" },
                { key: "rows", label: "Rows Read", align: "right" },
                { key: "seconds", label: "Elapsed (s)", align: "right" },
                { key: "rps", label: "Throughput (rows/sec)", align: "right" },
                { key: "env", label: "Environment" },
              ]}
            >
              {benchmark.map((rec) => (
                <tr key={rec.workers} className="hover:bg-noc-canvas font-mono text-xs">
                  <td className="px-3.5 py-2.5 font-semibold">{rec.workers}</td>
                  <td className="px-3.5 py-2.5 text-right tabular-nums">
                    {rec.rows.toLocaleString()}
                  </td>
                  <td className="px-3.5 py-2.5 text-right tabular-nums">
                    {rec.seconds.toFixed(3)}
                  </td>
                  <td className="px-3.5 py-2.5 text-right tabular-nums">
                    {rec.rows_per_sec.toLocaleString(undefined, {
                      maximumFractionDigits: 2,
                    })}
                  </td>
                  <td className="px-3.5 py-2.5 text-noc-muted">
                    {rec.env.cpu_count ?? "?"} CPUs · Python {rec.env.python_version ?? "?"} ·{" "}
                    {rec.env.os ?? "?"}
                  </td>
                </tr>
              ))}
            </Table>
          )}
        </section>
      </DataState>
    </div>
  );
}
