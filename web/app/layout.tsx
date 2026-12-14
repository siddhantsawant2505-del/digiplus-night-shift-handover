import type { Metadata } from "next";
import type { ReactNode } from "react";
import { ConsoleShell } from "@/components/ConsoleShell";
import { TimezoneProvider } from "@/lib/tz";
import "./globals.css";

export const metadata: Metadata = {
  title: "Network Monitoring Console",
  description: "NOC 48-hour KPI handover, outage incident, timeline, and sleeping-cell audit console.",
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body className="font-sans antialiased">
        <TimezoneProvider>
          <ConsoleShell>{children}</ConsoleShell>
        </TimezoneProvider>
      </body>
    </html>
  );
}
