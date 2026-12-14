"use client";

import { createContext, useContext, useState, type ReactNode } from "react";
import type { TimezoneMode } from "./types";

interface TzContextValue {
  tz: TimezoneMode;
  setTz: (tz: TimezoneMode) => void;
}

const TzContext = createContext<TzContextValue | undefined>(undefined);

export function TimezoneProvider({ children }: { children: ReactNode }) {
  const [tz, setTz] = useState<TimezoneMode>("IST");
  return <TzContext.Provider value={{ tz, setTz }}>{children}</TzContext.Provider>;
}

export function useTimezone(): TzContextValue {
  const ctx = useContext(TzContext);
  if (!ctx) {
    throw new Error("useTimezone must be used inside TimezoneProvider");
  }
  return ctx;
}
