// Pure helpers for the Data Explorer page (tested in explorer.test.ts).
import type { CatalogNamespace, Cell } from "./api";

/** What each layer holds, for the catalog tree. */
export const LAYERS: Record<string, string> = {
  bronze: "Feed messages exactly as received",
  silver: "Cleaned train movements, one row per report",
  gold: "Metrics the product reads",
  ref: "Reference data (locations)",
  ops: "Pipeline checks and maintenance runs",
};

export interface Example { label: string; sql: string }

// Real column names (checked against the catalog, 2026-12-12). `current_date` is UTC in the API.
export const EXAMPLES: Example[] = [
  {
    label: "Where delay started today",
    sql: `SELECT location_name, crs,
       sum(delay_gained_min) AS delay_min,
       sum(trains_gaining_delay) AS trains
FROM lake.gold.delay_hotspots
WHERE local_date = (SELECT max(local_date) FROM lake.gold.delay_hotspots)
GROUP BY ALL
ORDER BY delay_min DESC
LIMIT 20`,
  },
  {
    label: "Biggest knock-on incidents",
    sql: `SELECT local_date, location_name, cluster_start, primary_train_id,
       reactionary_trains, reactionary_delay_min
FROM lake.gold.reactionary_delay
ORDER BY reactionary_delay_min DESC
LIMIT 20`,
  },
  {
    label: "Operators, last 7 days",
    sql: `SELECT operator_name,
       sum(arrivals) AS arrivals,
       round(100.0 * sum(on_time_arrivals) / sum(arrivals), 1) AS on_time_pct
FROM lake.gold.punctuality_hourly
WHERE local_date > (SELECT max(local_date) FROM lake.gold.punctuality_hourly) - 7
GROUP BY ALL
HAVING sum(arrivals) >= 300
ORDER BY on_time_pct DESC`,
  },
  {
    label: "Latest quality checks",
    sql: `SELECT run_at, table_name, check_name, passed, value, rule
FROM lake.ops.quality_checks
ORDER BY run_at DESC
LIMIT 30`,
  },
  {
    label: "Compaction history",
    sql: `SELECT started_at, table_name, data_files_before, data_files_after,
       delete_files_before, delete_files_after, duration_s
FROM lake.ops.maintenance_runs
ORDER BY started_at DESC
LIMIT 30`,
  },
];

export function starterSql(sqlName: string): string {
  return `SELECT *\nFROM ${sqlName}\nLIMIT 100`;
}

/** The shape @codemirror/lang-sql completes from: catalog → schema → table → columns. */
export function completionSchema(catalog: CatalogNamespace[]): Record<string, Record<string, Record<string, string[]>>> {
  const lake: Record<string, Record<string, string[]>> = {};
  for (const ns of catalog) {
    lake[ns.namespace] = Object.fromEntries(ns.tables.map((t) => [t.name, t.columns]));
  }
  return { lake };
}

const NUMERIC = /^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|FLOAT|DOUBLE|DECIMAL)/;

export function isNumeric(type: string): boolean {
  return NUMERIC.test(type.toUpperCase());
}

/** A cell as text: NULL is shown as such; lists and structs as JSON. */
export function cellText(cell: Cell): string {
  if (cell === null) return "NULL";
  if (typeof cell === "object") return JSON.stringify(cell);
  return String(cell);
}

export function bytes(n: number | null): string {
  if (n === null) return "–";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = n;
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000;
    unit += 1;
  }
  return `${value >= 100 || unit === 0 ? Math.round(value) : value.toFixed(1)} ${units[unit]}`;
}

export function seconds(ms: number): string {
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`;
}

/** Snapshot times in UK local time, to the second. */
export function londonTime(iso: string): string {
  return new Date(iso).toLocaleString("en-GB", {
    timeZone: "Europe/London",
    day: "numeric",
    month: "short",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}
