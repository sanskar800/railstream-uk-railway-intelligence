import { useEffect, useMemo, useState } from "react";
import { Link, useLocation } from "react-router-dom";

import { api } from "../api";
import { LazyDelayMap } from "../components/LazyDelayMap";
import { HourBars } from "../components/HourBars";
import { useDay } from "../day";
import { clock, dayLabel, hourRange, num, pctText, placeName } from "../format";
import { useApi } from "../useApi";
import "./pulse.css";

const LIVE_REFRESH_MS = 60_000;

function Delta({ now, before, unit, better }: { now: number | null; before: number | null; unit: string; better: "up" | "down" }) {
  if (now === null || before === null || before === 0) return null;
  const diff = now - before;
  const good = better === "up" ? diff >= 0 : diff <= 0;
  const text = unit === "pts" ? `${diff >= 0 ? "+" : ""}${diff.toFixed(1)} pts` : `${diff >= 0 ? "+" : ""}${Math.round((100 * diff) / before)}%`;
  return <span className={good ? "delta good" : "delta bad"}>{text} vs last week</span>;
}

export function Pulse() {
  const [day] = useDay();
  const { search } = useLocation();
  const refresh = day ? undefined : LIVE_REFRESH_MS;
  const pulse = useApi(() => api.pulse(day), [day], refresh);
  const hotspots = useApi(() => api.hotspots(day, undefined, 40), [day], refresh);
  const incidents = useApi(() => api.incidents(day, 5), [day], refresh);
  const operators = useApi(() => api.operators(day, 14), [day], refresh);

  const p = pulse.data;
  const [hour, setHour] = useState<number | null>(null);
  const busiest = useMemo(
    () => (p ? p.hourly.reduce((a, b) => (b.passenger_delay_min > a.passenger_delay_min ? b : a)).hour : 0),
    [p],
  );
  useEffect(() => setHour(null), [day]);
  const sel = p ? p.hourly[hour ?? busiest] : undefined;
  const largest = (operators.data ?? []).slice().sort((a, b) => b.arrivals - a.arrivals).slice(0, 6);
  const live = !day;

  return (
    <main className="page">
      <section className="pulse-head">
        <div>
          <p className="eyebrow">Great Britain · all reporting trains</p>
          <h1 className="title">Network Pulse</h1>
        </div>
        <span className="pill">
          <span className="dot" style={{ background: live ? "#16a34a" : "var(--on-time-bar)" }} />
          {p ? (live ? `Live · ${dayLabel(p.day)} · refreshes every minute` : `${dayLabel(p.day)} · final`) : "Loading…"}
        </span>
      </section>

      {pulse.error && <p className="error">The data could not be loaded ({pulse.error}). It will retry.</p>}

      <section className="grid-4" aria-label="Headline numbers">
        <article className="card kpi">
          <h2>On time at destination</h2>
          <p className="kpi-value" style={{ color: "var(--on-time)" }}>{p ? pctText(p.on_time_pct) : "…"}</p>
          <p className="kpi-note">
            {p ? `${num(p.on_time_arrivals)} of ${num(p.arrivals)} passenger arrivals · within 5 min, 10 long distance` : ""}
          </p>
          {p && <Delta now={p.on_time_pct} before={p.same_weekday_last_week.on_time_pct} unit="pts" better="up" />}
        </article>
        <article className="card kpi">
          <h2>Delay created</h2>
          <p className="kpi-value">{p ? num(p.delay_created_min) : "…"}<span className="unit"> min</span></p>
          <p className="kpi-note">{p ? `All trains · ${num(p.passenger_delay_created_min)} min on passenger trains` : ""}</p>
          {p && <Delta now={p.delay_created_min} before={p.same_weekday_last_week.delay_created_min} unit="%" better="down" />}
        </article>
        <article className="card kpi">
          <h2>Late starts</h2>
          <p className="kpi-value">{p ? num(p.late_start_min) : "…"}<span className="unit"> min</span></p>
          <p className="kpi-note">{p ? `${pctText(p.late_start_share_pct)} of delay created was trains leaving their origin late` : ""}</p>
        </article>
        <article className="card kpi">
          <h2>Knock-on delay</h2>
          <p className="kpi-value" style={{ color: "var(--delay-strong)" }}>{p ? num(p.knock_on.minutes) : "…"}<span className="unit"> min</span></p>
          <p className="kpi-note">{p ? `${num(p.knock_on.trains)} trains dragged into ${num(p.knock_on.clusters)} incident clusters` : ""}</p>
        </article>
      </section>

      <section className="row">
        <article className="card chart-card">
          <div className="card-head">
            <h2>Delay created through the day</h2>
            <div className="legend">
              <span><i style={{ background: "var(--delay-soft)" }} />All trains</span>
              <span><i style={{ background: "var(--delay-strong)" }} />Passenger trains</span>
            </div>
          </div>
          {p ? (
            <HourBars
              hours={p.hourly.map((h) => ({ hour: h.hour, total: h.delay_min, part: h.passenger_delay_min }))}
              selected={hour ?? busiest}
              onSelect={setHour}
            />
          ) : (
            <div className="skeleton" style={{ height: 158 }} />
          )}
          <div className="axis mono"><span>00:00</span><span>06:00</span><span>12:00</span><span>18:00</span><span>23:00</span></div>
          {sel && (
            <div className="readout">
              <div><p>Hour</p><p className="mono strong">{hourRange(sel.hour)}</p></div>
              <div><p>All trains</p><p className="strong">{num(sel.delay_min)} min</p></div>
              <div><p>Passenger trains</p><p className="strong" style={{ color: "var(--delay-strong)" }}>{num(sel.passenger_delay_min)} min</p></div>
              <p className="readout-note">{hour === null ? "Busiest hour for passengers. Click any bar." : "Overnight bars are mostly freight."}</p>
            </div>
          )}
        </article>

        <article className="card map-card">
          <div className="card-head">
            <h2>Where delay was created</h2>
            <Link to={{ pathname: "/map", search }} className="on-dark">Open map</Link>
          </div>
          <LazyDelayMap hotspots={hotspots.data ?? []} compact />
          <p className="map-note">Circle area: delay created · {num(hotspots.data?.filter((h) => !h.on_map).length ?? 0)} of the top 40 are junctions without public coordinates</p>
        </article>
      </section>

      <section className="grid-3">
        <article className="card">
          <h2 className="list-title">Top delay creators</h2>
          {(hotspots.data ?? []).slice(0, 8).map((h) => (
            <div key={h.stanox} className="list-row">
              <span className="rank">{h.rank}</span>
              <div>
                <p className="strong">{placeName(h.name)}</p>
                <p className="small muted">{num(h.trains)} trains · {h.on_map ? `${num(h.late_start_min)} min from late starts` : "junction, not on the map"}</p>
              </div>
              <span className="strong">{num(h.delay_min)}</span>
            </div>
          ))}
        </article>

        <article className="card">
          <div className="card-head list-title">
            <h2>Biggest knock-on incidents</h2>
            <Link to={{ pathname: "/map", search }}>Watch ripple</Link>
          </div>
          {(incidents.data ?? []).map((i) => (
            <div key={`${i.stanox}-${i.cluster_start}`} className="incident">
              <div className="incident-head">
                <p className="strong">{placeName(i.name)}</p>
                <span className="mono small">{clock(i.cluster_start)}–{clock(i.cluster_end)}</span>
              </div>
              <p className="small">
                Started by <span className="mono strong">{i.primary_headcode}</span> · {num(i.reactionary_trains)} trains ·{" "}
                <span className="strong" style={{ color: "var(--delay-strong)" }}>{num(i.reactionary_delay_min)} min</span>
              </p>
            </div>
          ))}
        </article>

        <article className="card">
          <div className="card-head list-title">
            <h2>Largest operators</h2>
            <Link to={{ pathname: "/rankings", search }}>All rankings</Link>
          </div>
          {largest.map((o) => (
            <div key={o.toc_id} className="operator">
              <div className="operator-head">
                <span className="strong">{o.operator}</span>
                <span className="strong" style={{ color: "var(--on-time)" }}>{pctText(o.on_time_pct)}</span>
              </div>
              <div className="bar"><div style={{ width: `${o.on_time_pct ?? 0}%` }} /></div>
              <span className="small muted">{num(o.arrivals)} arrivals</span>
            </div>
          ))}
        </article>
      </section>
    </main>
  );
}
