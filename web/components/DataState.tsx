"use client";

import type { ReactNode } from "react";

interface DataStateProps {
  loading: boolean;
  error: string | null;
  empty: boolean;
  emptyTitle?: string;
  emptyDescription?: string;
  onRetry?: () => void;
  children: ReactNode;
}

export function DataState({
  loading,
  error,
  empty,
  emptyTitle = "No records found",
  emptyDescription = "Try clearing active filters or re-running the pipeline.",
  onRetry,
  children,
}: DataStateProps) {
  if (loading) {
    return (
      <div
        role="status"
        aria-label="Loading data"
        className="rounded-lg border border-noc-border bg-noc-surface p-5 space-y-3"
      >
        <div className="h-4 w-48 animate-pulse rounded bg-noc-subtle" />
        <div className="h-10 w-full animate-pulse rounded bg-noc-subtle" />
        <div className="h-10 w-full animate-pulse rounded bg-noc-subtle" />
        <div className="h-10 w-5/6 animate-pulse rounded bg-noc-subtle" />
      </div>
    );
  }

  if (error) {
    return (
      <div
        role="alert"
        className="rounded-lg border border-[#FECACA] bg-[#FEF2F2] p-5 text-[#991B1B]"
      >
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <p className="text-sm font-semibold">Failed to load telemetry data</p>
            <p className="mt-1 text-xs text-[#B91C1C] font-mono">{error}</p>
          </div>
          {onRetry && (
            <button
              type="button"
              onClick={onRetry}
              className="rounded-md border border-[#FCA5A5] bg-white px-3 py-1.5 text-xs font-semibold text-[#B91C1C] hover:bg-[#FEE2E2] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#B91C1C]"
            >
              Retry
            </button>
          )}
        </div>
      </div>
    );
  }

  if (empty) {
    return (
      <div className="rounded-lg border border-noc-border bg-noc-surface p-8 text-center">
        <p className="text-sm font-semibold text-noc-ink">{emptyTitle}</p>
        <p className="mt-1 text-xs text-noc-muted">{emptyDescription}</p>
      </div>
    );
  }

  return <>{children}</>;
}
