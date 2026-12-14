"use client";

import type { ReactNode } from "react";

export interface TableColumn {
  key: string;
  label: ReactNode;
  align?: "left" | "right";
  className?: string;
}

export function Table({
  columns,
  children,
  caption,
}: {
  columns: TableColumn[];
  children: ReactNode;
  caption?: string;
}) {
  return (
    <div className="overflow-x-auto rounded-lg border border-noc-border bg-noc-surface">
      <table className="min-w-full border-collapse text-left text-sm">
        {caption && <caption className="sr-only">{caption}</caption>}
        <thead className="border-b border-noc-border bg-noc-subtle text-xs font-semibold text-noc-muted">
          <tr>
            {columns.map((col) => (
              <th
                key={col.key}
                scope="col"
                className={`px-3.5 py-2.5 whitespace-nowrap ${
                  col.align === "right" ? "text-right" : "text-left"
                } ${col.className ?? ""}`}
              >
                {col.label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody className="divide-y divide-noc-border text-noc-ink">{children}</tbody>
      </table>
    </div>
  );
}
