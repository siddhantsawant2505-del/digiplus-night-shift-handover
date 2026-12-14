import type { Config } from "tailwindcss";

const config: Config = {
  content: [
    "./app/**/*.{js,ts,jsx,tsx,mdx}",
    "./components/**/*.{js,ts,jsx,tsx,mdx}",
    "./lib/**/*.{js,ts,jsx,tsx,mdx}",
  ],
  theme: {
    extend: {
      colors: {
        noc: {
          canvas: "#F6F7F9",
          surface: "#FFFFFF",
          subtle: "#EEF1F6",
          border: "#DDE2EA",
          ink: "#141923",
          muted: "#4B5565",
          accent: "#1E40AF",
          "accent-tint": "#EFF6FF",
          up: "#15803D",
          down: "#B91C1C",
          partial: "#B45309",
          missing: "#94A3B8",
        },
      },
      fontFamily: {
        sans: ["var(--font-sans)", "system-ui", "-apple-system", "sans-serif"],
        mono: ["var(--font-mono)", "ui-monospace", "SFMono-Regular", "monospace"],
      },
    },
  },
  plugins: [],
};

export default config;
