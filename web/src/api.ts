// Typed client for the RailStream API (serve/app.py). One declaration per response shape: a
// renamed field fails `tsc` instead of rendering blanks.

export interface Days { first_day: string; last_day: string }

export interface Pulse {
  day: string;
  on_time_pct: number | null;
  arrivals: number;
  on_time_arrivals: number;
  delay_created_min: number;
  passenger_delay_created_min: number;
  late_start_min: number;
  late_start_share_pct: number | null;
  knock_on: { clusters: number; trains: number; minutes: number };
  hourly: { hour: number; delay_min: number; passenger_delay_min: number }[];
  same_weekday_last_week: { day: string; on_time_pct: number | null; delay_created_min: number };
}

export interface Hotspot {
  rank: number;
  stanox: string;
  name: string;
  crs: string | null;
  delay_min: number;
  passenger_delay_min: number;
  late_start_min: number;
  trains: number;
  latitude: number | null;
  longitude: number | null;
  on_map: boolean;
}

export interface Incident {
  stanox: string;
  name: string;
  crs: string | null;
  cluster_start: string;
  cluster_end: string;
  primary_headcode: string | null;
  primary_delay_min: number;
  reactionary_trains: number;
  reactionary_delay_min: number;
  passenger_reactionary_delay_min: number;
  delay_events: number;
  latitude: number | null;
  longitude: number | null;
  on_map: boolean;
}

/** Another incident the same train was part of (where the delay came from or went on to). */
export interface LinkedIncident {
  stanox: string;
  name: string;
  crs: string | null;
  cluster_start: string;
  time: string;
  gain_min: number;
  latitude: number | null;
  longitude: number | null;
  on_map: boolean;
}

export interface IncidentEvent {
  seq: number;
  train_id: string;
  headcode: string;
  toc_id: string;
  operator: string | null;
  is_passenger: boolean;
  is_primary_train: boolean;
  time: string;
  gain_min: number;
  delay_min: number;
  later_gain_min: number;
  later_recovered_min: number;
  went_to: {
    stanox: string;
    name: string;
    crs: string | null;
    time: string;
    delay_min: number;
    public_delay_min: number | null;
    latitude: number | null;
    longitude: number | null;
    on_map: boolean;
  };
  came_from: LinkedIncident | null;
  went_on_to: LinkedIncident | null;
}

export interface IncidentDetail extends Incident {
  day: string;
  spread: {
    trains: number;
    places_reached: number;
    late_at_last_report: number;
    minutes_late_at_last_report: number;
    trains_in_later_incidents: number;
  };
  events: IncidentEvent[];
}

export interface JourneyCandidate {
  train_id: string;
  headcode: string;
  operator: string | null;
  origin: { name: string; crs: string | null; time: string };
  destination: { name: string; crs: string | null; time: string };
  reports: number;
}

export interface JourneyStop {
  seq: number;
  stanox: string;
  name: string;
  crs: string | null;
  event: "ARRIVAL" | "DEPARTURE";
  planned: string;
  public: string | null;
  actual: string;
  platform: string | null;
  delay_min: number;
  public_delay_min: number | null;
  gained_min: number;
  recovered_min: number;
  latitude: number | null;
  longitude: number | null;
  on_map: boolean;
}

export interface JourneyLoss {
  seq: number;
  stanox: string;
  name: string;
  crs: string | null;
  time: string;
  gain_min: number;
  delay_min: number;
  late_start: boolean;
  in_gold: boolean;
  incident: {
    stanox: string;
    cluster_start: string;
    cluster_end: string;
    role: "started" | "started_earlier" | "caught";
    primary_headcode: string;
    primary_gain_min: number;
    trains: number;
    knock_on_min: number;
  } | null;
}

export interface Journey {
  train_id: string;
  headcode: string;
  operator: string | null;
  toc_id: string;
  day: string;
  starts_with_departure: boolean;
  origin: JourneyStop;
  last_report: JourneyStop;
  has_public_times: boolean;
  breakdown: {
    start_delay_min: number;
    lost_min: number;
    recovered_min: number;
    small_steps_min: number;
    final_delay_min: number;
  };
  losses: JourneyLoss[];
  recoveries: { seq: number; name: string; crs: string | null; time: string; recovered_min: number }[];
  stops: JourneyStop[];
}

export type RankingKind = "operators" | "stations" | "delay";

export interface RankingRow {
  key: string;
  name: string;
  crs: string | null;
  group: string | null;
  rank: number;
  previous_rank: number | null;
  movement: number | null; // positive = moved towards rank 1
  value: number; // on-time % (operators, stations) or minutes of delay created (delay)
  previous_value: number | null;
  arrivals?: number;
  avg_delay_min?: number;
  passenger_delay_min?: number;
  late_start_share_pct?: number | null;
  trend: (number | null)[];
}

export interface Rankings {
  kind: RankingKind;
  day: string;
  period_days: number;
  period: [string, string];
  previous_period: [string, string];
  min_arrivals: number | null;
  trend_days: string[];
  total: number; // ranked in the period
  matched: number; // after the search
  rows: RankingRow[];
}

export interface OperatorRank {
  rank: number;
  toc_id: string;
  operator: string;
  service_group: string;
  arrivals: number;
  on_time_pct: number | null;
  period_on_time_pct: number | null;
  daily: { day: string; on_time_pct: number | null }[];
}

export interface Station {
  stanox: string;
  name: string;
  crs: string | null;
  latitude: number | null;
  longitude: number | null;
  day: string;
  delay_created_min: number;
  trains_delayed: number;
  late_start_min: number;
  late_start_share_pct: number | null;
  rank: number | null;
  hourly: { hour: number; delay_min: number; trains: number; late_start_min: number }[];
  incidents: Incident[];
}

// --- System status (serve/status.py, metrics.md §8b) ---

export type Health = "ok" | "late" | "down" | "unknown";

export interface StatusLayer {
  key: "feed" | "bronze" | "silver" | "gold" | "end_to_end";
  label: string;
  meaning: string;
  age_s: number | null;
  ok_s: number;
  late_s: number;
  state: Health;
}

export interface StatusJob {
  dag_id: string;
  state: string | null;
  started_at: string | null;
  ended_at: string | null;
  duration_s: number | null;
  last_success_at: string | null;
  days: { day: string; ok: number; failed: number }[];
}

export interface QualityCheck {
  table_name: string;
  check_name: string;
  description: string | null;
  passed: boolean;
  value: number | null;
  rule: string;
}

export interface MaintenanceRun {
  table_name: string;
  started_at: string;
  duration_s: number | null;
  data_files_before: number | null;
  data_files_after: number | null;
  delete_files_before: number | null;
  delete_files_after: number | null;
  snapshots_before: number | null;
  snapshots_after: number | null;
  data_bytes_before: number | null;
  data_bytes_after: number | null;
}

export interface SystemStatus {
  now: string;
  overall: { state: Health; problems: { level: Health; text: string }[] };
  lake_readable: boolean;
  monitor: { measured_at: string | null; age_s: number | null; reporting: boolean; errors: string[] };
  layers: StatusLayer[];
  disk_used_pct: number | null;
  jobs: StatusJob[];
  containers: { service: string; state: string; health: string | null; exit_code: number; restarts: number; started_at: string }[];
  alarms: { readable: boolean; reason?: string; items?: { name: string; status: string; severity: string; since: string | null }[] };
  quality: {
    latest: { run_at: string; checked_day: string; checks: number; passed: number } | null;
    checks: QualityCheck[];
    runs: { run_at: string; checked_day: string; checks: number; passed: number }[];
  };
  maintenance: { started_at: string | null; tables: MaintenanceRun[] };
  history: { bucket_s: number; t: number[]; feed: (number | null)[]; bronze: (number | null)[]; silver: (number | null)[]; gold: (number | null)[]; disk: (number | null)[] };
}

// --- Data Explorer (serve/explorer.py, ADR-019) ---

export interface ExplorerSession { enabled: boolean; signed_in: boolean }
export interface CatalogTable { name: string; columns: string[] }
export interface CatalogNamespace { namespace: string; tables: CatalogTable[] }

export interface TableSnapshot {
  snapshot_id: string;
  committed_at: string;
  operation: string | null;
  added_records: number | null;
  deleted_records: number | null;
  added_files: number | null;
  added_position_deletes: number | null;
  total_records: number | null;
  total_data_files: number | null;
}

export interface TableDetail {
  namespace: string;
  table: string;
  sql_name: string;
  location: string;
  format_version: number;
  last_updated: string | null;
  current_snapshot_id: string | null;
  records: number | null;
  data_files: number | null;
  delete_files: number | null;
  position_deletes: number | null;
  size_bytes: number | null;
  columns: { id: number; name: string; type: string; required: boolean; doc: string | null }[];
  partitioning: { name: string; source: string | null; transform: string }[];
  sort_order: { source: string | null; direction: string | null; transform: string | null }[];
  properties: Record<string, string>;
  snapshot_count: number;
  snapshots: TableSnapshot[];
}

export type Cell = string | number | boolean | null | Cell[] | { [key: string]: Cell };

export interface QueryResult {
  columns: { name: string; type: string }[];
  rows: Cell[][];
  truncated: boolean;
  elapsed_ms: number;
  row_cap?: number;
  sql?: string;
}

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

async function get<T>(path: string, params: Record<string, string | number | undefined> = {}): Promise<T> {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== "") query.set(key, String(value));
  }
  const url = `/api${path}${query.size ? `?${query}` : ""}`;
  const response = await fetch(url, { headers: { Accept: "application/json" } });
  if (!response.ok) {
    const detail = await response.json().catch(() => ({}));
    throw new ApiError(response.status, (detail as { detail?: string }).detail ?? response.statusText);
  }
  return (await response.json()) as T;
}

async function send(path: string, body: unknown, accept = "application/json"): Promise<Response> {
  const response = await fetch(`/api${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: accept },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => ({}));
    const message = (detail as { detail?: unknown }).detail;
    throw new ApiError(response.status, typeof message === "string" ? message : response.statusText);
  }
  return response;
}

export const explorer = {
  session: () => get<ExplorerSession>("/explorer/session"),
  login: (password: string) => send("/explorer/login", { password }).then(() => undefined),
  logout: () => send("/explorer/logout", {}).then(() => undefined),
  catalog: () => get<CatalogNamespace[]>("/explorer/catalog"),
  table: (namespace: string, table: string) =>
    get<TableDetail>(`/explorer/tables/${encodeURIComponent(namespace)}/${encodeURIComponent(table)}`),
  preview: (namespace: string, table: string) =>
    get<QueryResult>(`/explorer/tables/${encodeURIComponent(namespace)}/${encodeURIComponent(table)}/preview`),
  query: (sql: string) => send("/explorer/query", { sql }).then((r) => r.json() as Promise<QueryResult>),
  csv: (sql: string) =>
    send("/explorer/query.csv", { sql }, "text/csv").then(async (r) => ({
      blob: await r.blob(),
      filename: /filename="([^"]+)"/.exec(r.headers.get("Content-Disposition") ?? "")?.[1] ?? "railstream-query.csv",
      truncated: r.headers.get("X-Truncated") === "1",
    })),
};

export const api = {
  days: () => get<Days>("/days"),
  pulse: (day?: string) => get<Pulse>("/pulse", { day }),
  hotspots: (day?: string, hour?: number, limit = 25) => get<Hotspot[]>("/hotspots", { day, hour, limit }),
  incidents: (day?: string, limit = 20) => get<Incident[]>("/incidents", { day, limit }),
  incident: (stanox: string, start: string) =>
    get<IncidentDetail>(`/incidents/${encodeURIComponent(stanox)}/${encodeURIComponent(start)}`),
  journeys: (headcode: string, day?: string) => get<JourneyCandidate[]>("/journeys", { headcode, day }),
  journey: (trainId: string, day?: string) => get<Journey>(`/journeys/${encodeURIComponent(trainId)}`, { day }),
  rankings: (kind: RankingKind, period: number, day?: string, view: { order?: "best" | "worst"; q?: string; limit?: number } = {}) =>
    get<Rankings>("/rankings", { kind, period, day, ...view }),
  operators: (day?: string, days = 14) => get<OperatorRank[]>("/rankings/operators", { day, days }),
  status: () => get<SystemStatus>("/status"),
  station: (code: string, day?: string) => get<Station>(`/stations/${encodeURIComponent(code)}`, { day }),
};
