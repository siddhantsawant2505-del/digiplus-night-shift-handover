"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useState, type ReactNode } from "react";
import { getHandoverStatus, subscribeHandoverStatus, type HandoverStatus } from "@/lib/api";
import { useTimezone } from "@/lib/tz";
import { Badge } from "./Badge";

const NAV_TABS = [
  { href: "/incidents", label: "Incidents" },
  { href: "/timeline", label: "Timeline" },
  { href: "/sleeping", label: "Sleeping Cells" },
  { href: "/evaluation", label: "Evaluation" },
] as const;

export function ConsoleShell({ children }: { children: ReactNode }) {
  const pathname = usePathname();
  const { tz, setTz } = useTimezone();
  const [handover, setHandover] = useState<HandoverStatus>(() => getHandoverStatus());

  useEffect(() => {
    return subscribeHandoverStatus(setHandover);
  }, []);

  return (
    <div className="flex min-h-screen flex-col bg-noc-canvas text-noc-ink">
      <header className="sticky top-0 z-30 border-b border-noc-border bg-noc-surface">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-4 px-5 py-2.5">
          <div className="flex items-center gap-6">
            <div>
              <h1 className="text-base font-semibold tracking-tight text-noc-ink">
                Network Monitoring Console
              </h1>
              <p className="text-xs text-noc-muted">
                48h RAN KPI Handover Audit (07–08 Dec 2026)
              </p>
            </div>

            <nav aria-label="Primary console sections" className="flex items-center gap-1">
              {NAV_TABS.map((tab) => {
                const active = pathname === tab.href || pathname.startsWith(`${tab.href}/`);
                return (
                  <Link
                    key={tab.href}
                    href={tab.href}
                    aria-current={active ? "page" : undefined}
                    className={`rounded-md px-3 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent ${
                      active
                        ? "bg-noc-accent-tint text-noc-accent"
                        : "text-noc-muted hover:bg-noc-subtle hover:text-noc-ink"
                    }`}
                  >
                    {tab.label}
                  </Link>
                );
              })}
            </nav>
          </div>

          <div className="flex items-center gap-2">
            <span className="text-xs font-medium text-noc-muted">Display TZ</span>
            <div
              role="group"
              aria-label="Timezone toggle"
              className="inline-flex rounded-md border border-noc-border bg-noc-subtle p-0.5"
            >
              {(["IST", "UTC"] as const).map((zone) => {
                const selected = tz === zone;
                return (
                  <button
                    key={zone}
                    type="button"
                    aria-pressed={selected}
                    onClick={() => setTz(zone)}
                    className={`rounded px-2.5 py-1 text-xs font-semibold transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-noc-accent ${
                      selected
                        ? "bg-noc-surface text-noc-accent shadow-sm"
                        : "text-noc-muted hover:text-noc-ink"
                    }`}
                  >
                    {zone}
                  </button>
                );
              })}
            </div>
          </div>
        </div>
      </header>

      <main className="mx-auto w-full max-w-[1440px] flex-1 px-5 py-5">{children}</main>

      <footer className="border-t border-noc-border bg-noc-surface">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-3 px-5 py-2.5 text-xs text-noc-muted">
          <div className="flex items-center gap-2 font-mono">
            <span>handover_ref: {handover.ref ?? "loading..."}</span>
            {handover.missingWarning && (
              <Badge tone="red">
                WARNING: missing or mismatched handover_ref in API response
              </Badge>
            )}
          </div>
          <span>All timestamps converted from UTC ({tz === "IST" ? "UTC+5:30" : "UTC"})</span>
        </div>
      </footer>
    </div>
  );
}
