// Pure helpers for the System Status page (tested in status.test.ts).
import type { Health } from "./api";

/** "now", "45 s", "13 min", "2 h 5 min", "3 d 4 h". */
export function age(seconds: number | null): string {
  if (seconds === null) return "–";
  const s = Math.round(seconds);
  if (s < 5) return "now";
  if (s < 90) return `${s} s`;
  const min = Math.round(s / 60);
  if (min < 90) return `${min} min`;
  const h = Math.floor(min / 60);
  if (h < 48) return `${h} h${min % 60 ? ` ${min % 60} min` : ""}`;
  const d = Math.floor(h / 24);
  return `${d} d${h % 24 ? ` ${h % 24} h` : ""}`;
}

/** How long something took: like `age`, but a few seconds is "3 s", not "now". */
export function took(seconds: number | null): string {
  if (seconds === null) return "–";
  return seconds < 90 ? `${Math.max(1, Math.round(seconds))} s` : age(seconds);
}

/** Seconds since an ISO time, from the server's clock (`now`), so a skewed laptop clock does not matter. */
export function since(iso: string | null, nowIso: string): number | null {
  return iso ? Math.max(0, (Date.parse(nowIso) - Date.parse(iso)) / 1000) : null;
}

export const STATE_LABEL: Record<Health, string> = { ok: "Healthy", late: "Behind", down: "Down", unknown: "Unknown" };
export const STATE_ICON: Record<Health, string> = { ok: "✓", late: "!", down: "✕", unknown: "?" };

export const HEADLINE: Record<Health, string> = {
  ok: "All systems normal",
  late: "Some parts need attention",
  down: "Something is down",
  unknown: "Status unknown",
};

/** The scheduled jobs (orchestration/dags/), in words. */
export const JOBS: Record<string, { label: string; schedule: string; does: string }> = {
  build_gold: {
    label: "Gold build",
    schedule: "Every 15 min, not 03:00–03:59 UTC",
    does: "dbt rebuilds the last 3 days of gold and tests it",
  },
  iceberg_maintenance: {
    label: "Maintenance",
    schedule: "Daily 03:00 UTC",
    does: "Compacts files, folds in deletes, expires old snapshots",
  },
  quality_checks: {
    label: "Quality checks",
    schedule: "Daily 04:30 UTC",
    does: "Checks yesterday's data: volume, gaps, duplicates, freshness",
  },
  refresh_corpus: {
    label: "Reference refresh",
    schedule: "Mon and Thu 04:00 UTC",
    does: "Reloads location reference data (CORPUS)",
  },
};

/** A day's runs as a state: all good, some failed, all failed, or none ran. */
export function dayState(day: { ok: number; failed: number } | undefined): Health {
  if (!day || day.ok + day.failed === 0) return "unknown";
  if (day.failed === 0) return "ok";
  return day.ok === 0 ? "down" : "late";
}

/** The last `n` UTC dates up to `nowIso`, oldest first (so missing days show as gaps). */
export function lastDays(nowIso: string, n: number): string[] {
  const end = Date.parse(nowIso.slice(0, 10) + "T00:00:00Z");
  return Array.from({ length: n }, (_, i) => new Date(end - (n - 1 - i) * 86_400_000).toISOString().slice(0, 10));
}

export function jobState(state: string | null): Health {
  if (state === "success") return "ok";
  if (state === "failed") return "down";
  if (state === "running" || state === "queued") return "ok";
  return "unknown";
}

/** "1,484 → 300" for before/after counts. */
export function change(before: number | null, after: number | null): string {
  if (before === null || after === null) return "–";
  return `${before.toLocaleString("en-GB")} → ${after.toLocaleString("en-GB")}`;
}

/** A quality-check value as text: whole numbers plain, ratios to 2 places. */
export function checkValue(value: number | null): string {
  if (value === null) return "–";
  return Number.isInteger(value) ? value.toLocaleString("en-GB") : value.toFixed(2);
}
