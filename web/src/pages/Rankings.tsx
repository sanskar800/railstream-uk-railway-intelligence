import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";

import { api, type RankingKind, type RankingRow } from "../api";
import { Sparkline } from "../components/Sparkline";
import { useDay } from "../day";
import { dayLabel, num, pctText, placeName } from "../format";
import { useApi } from "../useApi";
import "./rankings.css";

const KINDS: { id: RankingKind; label: string }[] = [
  { id: "operators", label: "Operators" },
  { id: "stations", label: "Stations" },
  { id: "delay", label: "Where delay starts" },
];
const PERIODS = [
  { days: 1, label: "Day" },
  { days: 7, label: "7 days" },
  { days: 14, label: "14 days" },
];
const GROUPS: Record<string, string> = { long_distance: "Long distance", regional: "Regional" };
const SHOWN = 50;
const MOST = 500; // the API's largest page

const ABOUT: Record<RankingKind, string> = {
  operators:
    "Passenger trains arriving at their final stop within 5 minutes of the public timetable (10 minutes for long-distance operators). PPM-style: cancellations are not counted.",
  stations:
    "Trains whose journey ends at the station, arriving within 5 minutes (10 for long distance) of the public timetable. It says how reliably trains reach the station as their last stop, not how trains passing through behave.",
  delay:
    "Minutes of delay created at each place: trains losing 3 or more minutes there, including trains leaving late from their first stop. Rank 1 created the most. Junctions and yards have no public station.",
};

function shortDay(day: string): string {
  return dayLabel(day).split(" ").slice(1, 3).join(" ");
}

function Movement({ row, kind }: { row: RankingRow; kind: RankingKind }) {
  if (row.movement === null) return <span className="move new" title="Not ranked in the previous period">new</span>;
  if (row.movement === 0) return <span className="move same" aria-label="No change">–</span>;
  const up = row.movement > 0;
  // Up the table is good news for punctuality, bad news for delay created.
  const good = kind === "delay" ? !up : up;
  return (
    <span className={`move ${good ? "good" : "bad"}`} aria-label={`${up ? "Up" : "Down"} ${Math.abs(row.movement)} places`}>
      {up ? "▲" : "▼"} {Math.abs(row.movement)}
    </span>
  );
}

export function Rankings() {
  const [day] = useDay();
  const [params, setParams] = useSearchParams();
  const kind = (KINDS.find((k) => k.id === params.get("kind"))?.id ?? "operators") as RankingKind;
  const period = PERIODS.find((p) => String(p.days) === params.get("period"))?.days ?? 7;
  const [group, setGroup] = useState<string>("all");
  const [search, setSearch] = useState("");
  const [query, setQuery] = useState("");
  const [worstFirst, setWorstFirst] = useState(false);
  const [showAll, setShowAll] = useState(false);
  // Search on the server (all 4,000+ places), after a pause in typing.
  useEffect(() => {
    const timer = window.setTimeout(() => setQuery(search.trim()), 250);
    return () => window.clearTimeout(timer);
  }, [search]);
  const order = worstFirst ? "worst" : "best";
  const limit = showAll ? MOST : SHOWN;
  const data = useApi(
    () => api.rankings(kind, period, day, { order, q: kind === "operators" ? undefined : query || undefined, limit }),
    [kind, period, day, order, query, limit],
  );
  const set = (key: string, value: string) => {
    const next = new URLSearchParams(params);
    next.set(key, value);
    setParams(next, { replace: true });
    setShowAll(false);
  };

  const r = data.data;
  const rows = useMemo(() => {
    const list = r?.rows ?? [];
    return kind === "operators" && group !== "all" ? list.filter((x) => x.group === group) : list;
  }, [r, kind, group]);
  const shown = rows;
  const isDelay = kind === "delay";

  return (
    <main className="page rankings-page">
      <section className="rankings-head">
        <div>
          <p className="eyebrow">Rankings</p>
          <h1 className="title">{isDelay ? "Where delay starts" : kind === "stations" ? "Stations by on-time arrivals" : "Operators by on-time arrivals"}</h1>
          {r && (
            <p className="muted">
              {period === 1 ? dayLabel(r.period[1]) : `${shortDay(r.period[0])} – ${shortDay(r.period[1])}`}, compared with{" "}
              {period === 1 ? dayLabel(r.previous_period[1]) : `${shortDay(r.previous_period[0])} – ${shortDay(r.previous_period[1])}`}
            </p>
          )}
        </div>
        <div className="rankings-controls">
          <div role="group" aria-label="Ranking" className="segmented light">
            {KINDS.map((k) => (
              <button key={k.id} type="button" aria-pressed={kind === k.id} className={kind === k.id ? "on" : ""} onClick={() => set("kind", k.id)}>
                {k.label}
              </button>
            ))}
          </div>
          <div role="group" aria-label="Period" className="segmented light">
            {PERIODS.map((p) => (
              <button key={p.days} type="button" aria-pressed={period === p.days} className={period === p.days ? "on" : ""} onClick={() => set("period", String(p.days))}>
                {p.label}
              </button>
            ))}
          </div>
        </div>
      </section>

      <section className="card">
        <div className="table-tools">
          {kind === "operators" ? (
            <div role="group" aria-label="Operator group" className="chips">
              {["all", "long_distance", "regional"].map((g) => (
                <button key={g} type="button" aria-pressed={group === g} className={group === g ? "on" : ""} onClick={() => setGroup(g)}>
                  {g === "all" ? "All operators" : GROUPS[g]}
                </button>
              ))}
            </div>
          ) : (
            <input className="table-search" placeholder="Find a place or CRS code" value={search} onChange={(e) => setSearch(e.target.value)} aria-label="Find a place" />
          )}
          <button type="button" className="link-button" onClick={() => setWorstFirst((w) => !w)}>
            {isDelay ? (worstFirst ? "Most delay first" : "Least delay first") : worstFirst ? "Best first" : "Worst first"}
          </button>
        </div>

        {data.error && <p className="error">The rankings could not be loaded ({data.error}).</p>}
        {!r && !data.error && <div className="skeleton" style={{ height: 320 }} />}
        {r && kind !== "operators" && (
          <p className="small muted">{query ? `${num(r.matched)} of ${num(r.total)} match` : `${num(r.total)} ranked`}</p>
        )}
        {r && (
          <div className="table-scroll">
            <table className="ranking-table">
              <thead>
                <tr>
                  <th className="num">#</th>
                  <th>Move</th>
                  <th>{kind === "operators" ? "Operator" : "Place"}</th>
                  <th className="num">{isDelay ? "Delay created" : "On time"}</th>
                  <th className="num">{isDelay ? "On passenger trains" : "Arrivals"}</th>
                  <th className="num">{isDelay ? "From late starts" : "Average delay"}</th>
                  <th>Last 28 days</th>
                </tr>
              </thead>
              <tbody>
                {shown.map((row) => (
                  <tr key={row.key}>
                    <td className="num mono">{row.rank}</td>
                    <td><Movement row={row} kind={kind} /></td>
                    <td>
                      <span className="strong">{kind === "operators" ? row.name : placeName(row.name)}</span>
                      <span className="small muted">
                        {row.crs ? ` · ${row.crs}` : ""}
                        {row.group ? ` · ${GROUPS[row.group] ?? row.group}` : ""}
                      </span>
                    </td>
                    <td className="num">
                      {isDelay ? (
                        <span className="strong delay-text">{num(row.value)} min</span>
                      ) : (
                        <span className="pct-cell">
                          <span className="strong">{pctText(row.value)}</span>
                          <span className="pct-bar"><span style={{ width: `${row.value}%` }} /></span>
                        </span>
                      )}
                    </td>
                    <td className="num">{isDelay ? `${num(row.passenger_delay_min)} min` : num(row.arrivals)}</td>
                    <td className="num">{isDelay ? pctText(row.late_start_share_pct) : `${row.avg_delay_min} min`}</td>
                    <td>
                      <Sparkline
                        values={row.trend}
                        highlightLast={period}
                        floor={isDelay ? 0 : undefined}
                        label={`${isDelay ? "Delay created" : "On-time %"} per day over the last 28 days`}
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            {rows.length === 0 && <p className="muted">Nothing matches.</p>}
            {r.matched > SHOWN && (
              <button type="button" className="link-button" onClick={() => setShowAll((s) => !s)}>
                {showAll ? `Show the first ${SHOWN}` : r.matched > MOST ? `Show ${MOST} of ${num(r.matched)}` : `Show all ${num(r.matched)}`}
              </button>
            )}
          </div>
        )}
      </section>

      <p className="small muted about">
        {ABOUT[kind]}
        {r?.min_arrivals ? ` Ranked only with at least ${num(r.min_arrivals)} arrivals in the period, so a handful of trains cannot decide a place.` : ""}{" "}
        Movement compares ranks with the previous period of the same length; the shaded part of each trend is the ranked period.
      </p>
    </main>
  );
}
