"use client";

import type { ReactNode } from "react";

export type BadgeTone = "green" | "red" | "amber" | "slate" | "blue" | "neutral";

const TONE_CLASSES: Record<BadgeTone, string> = {
  green: "bg-[#ECFDF5] text-[#15803D] border-[#A7F3D0]",
  red: "bg-[#FEF2F2] text-[#B91C1C] border-[#FECACA]",
  amber: "bg-[#FFFBEB] text-[#B45309] border-[#FDE68A]",
  slate: "bg-[#F1F5F9] text-[#334155] border-[#CBD5E1]",
  blue: "bg-[#EFF6FF] text-[#1E40AF] border-[#BFDBFE]",
  neutral: "bg-noc-subtle text-noc-ink border-noc-border",
};

export function Badge({
  children,
  tone = "neutral",
  title,
  className = "",
}: {
  children: ReactNode;
  tone?: BadgeTone;
  title?: string;
  className?: string;
}) {
  return (
    <span
      title={title}
      className={`inline-flex items-center gap-1 rounded border px-2 py-0.5 text-xs font-medium leading-tight whitespace-nowrap ${TONE_CLASSES[tone]} ${className}`}
    >
      {children}
    </span>
  );
}
