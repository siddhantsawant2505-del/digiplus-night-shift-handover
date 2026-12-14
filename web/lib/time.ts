import type { TimezoneMode } from "./types";

const MONTHS = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
];

const IST_OFFSET_MS = 330 * 60 * 1000;
export const GRID_START_UTC_MS = Date.UTC(2026, 11, 7, 0, 0, 0);
export const INTERVAL_MINUTES = 5;
export const TOTAL_INTERVALS = 576;

function pad2(n: number): string {
  return String(n).padStart(2, "0");
}

export function formatUtcMs(utcMs: number, tz: TimezoneMode): string {
  const shifted = new Date(tz === "IST" ? utcMs + IST_OFFSET_MS : utcMs);
  const day = pad2(shifted.getUTCDate());
  const month = MONTHS[shifted.getUTCMonth()];
  const hours = pad2(shifted.getUTCHours());
  const mins = pad2(shifted.getUTCMinutes());
  return `${day} ${month} ${hours}:${mins} ${tz}`;
}

export function formatTimestamp(isoString: string | null | undefined, tz: TimezoneMode): string {
  if (!isoString) return "-";
  const ms = Date.parse(isoString);
  if (Number.isNaN(ms)) return isoString;
  return formatUtcMs(ms, tz);
}

export function formatIntervalIndex(index: number, tz: TimezoneMode): string {
  const ms = GRID_START_UTC_MS + index * INTERVAL_MINUTES * 60 * 1000;
  return formatUtcMs(ms, tz);
}

export function formatDuration(minutes: number): string {
  if (!Number.isFinite(minutes) || minutes < 0) return "-";
  const hrs = Math.floor(minutes / 60);
  const mins = Math.round(minutes % 60);
  if (hrs === 0) return `${mins}m`;
  if (mins === 0) return `${hrs}h`;
  return `${hrs}h ${mins}m`;
}

export function tsToIntervalIndex(isoString: string): number {
  const ms = Date.parse(isoString);
  if (Number.isNaN(ms)) return -1;
  return Math.round((ms - GRID_START_UTC_MS) / (INTERVAL_MINUTES * 60 * 1000));
}
