import { useEffect, useMemo, useState } from "react";

import { api, type Incident } from "../api";
import { LazyDelayMap } from "../components/LazyDelayMap";
import { useDay } from "../day";
import { clock, dayLabel, hourRange, num, pctText, placeName } from "../format";
import { useApi } from "../useApi";
import "./map-page.css";

type Layer = "delay" | "late" | "knock";
const LAYERS: { id: Layer; label: string }[] = [
  { id: "delay", label: "Delay created" },
  { id: "late", label: "Late starts" },
  { id: "knock", label: "Knock-on" },
];
const PLAY_STEP_MS = 1500;

function Ripple({ incident, onClose }: { incident: Incident; onClose: () => void }) {
  return (
    <section className="ripple" aria-label="Ripple">
      <div className="ripple-head">
        <h3>Ripple · {placeName(incident.name)}</h3>
        <button type="button" className="link-button" onClick={onClose}>Close</button>
      </div>
      <ol className="timeline">
        <li>
          <span className="mono strong">{clock(incident.cluster_start)}</span>
          <i className="tl-dot primary" />
          <p>Train <span className="mono strong">{incident.primary_headcode}</span> loses {num(incident.primary_delay_min)} min here. The incident opens.</p>
        </li>
        <li>
          <span />
          <i className="tl-dot ring" />
          <p><span className="strong">{num(incident.reactionary_trains)} more trains</span> lose 3+ min at the same place, each within 30 min of the last.</p>
        </li>
        <li>
          <span className="mono strong">{clock(incident.cluster_end)}</span>
          <i className="tl-dot end" />
          <p>The incident closes: <span className="strong delay-text">{num(incident.reactionary_delay_min)} min</span> of knock-on delay over {num(incident.delay_events)} delay events ({num(incident.passenger_reactionary_delay_min)} min on passenger trains).</p>
        </li>
      </ol>
      {!incident.on_map && <p className="small muted">This location has no public coordinates, so the ripple cannot be drawn on the map.</p>}
    </section>
  );
}

export function MapPage() {
  const [day] = useDay();
  const [layer, setLayer] = useState<Layer>("delay");
  const [hour, setHour] = useState<number | null>(null);
  const [playing, setPlaying] = useState(false);
  const [selected, setSelected] = useState<string | undefined>();
  const [ripple, setRipple] = useState<Incident | null>(null);

  const pulse = useApi(() => api.pulse(day), [day]);
  const hotspots = useApi(() => api.hotspots(day, hour ?? undefined, 100), [day, hour]);
  const incidents = useApi(() => api.incidents(day, 12), [day]);
  const station = useApi(
    () => (selected ? api.station(selected, day) : Promise.resolve(undefined)),
    [selected, day],
  );

  useEffect(() => {
    setHour(null);
    setSelected(undefined);
    setRipple(null);
    setPlaying(false);
  }, [day]);

  // Replay the day: step through the hours.
  useEffect(() => {
    if (!playing) return;
    const timer = window.setInterval(() => setHour((h) => (h === null || h >= 23 ? 0 : h + 1)), PLAY_STEP_MS);
    return () => window.clearInterval(timer);
  }, [playing]);

  const hours = pulse.data?.hourly ?? [];
  const maxHour = Math.max(1, ...hours.map((h) => h.delay_min));
  const unmapped = useMemo(() => (hotspots.data ?? []).filter((h) => !h.on_map).slice(0, 6), [hotspots.data]);
  const shownTotal = hour === null ? pulse.data?.delay_created_min : hours[hour]?.delay_min;
  const s = station.data;

  return (
    <main className="map-page">
      <section className="map-main" aria-label="Map">
        <div className="map-toolbar">
          <div role="group" aria-label="Layer" className="segmented dark">
            {LAYERS.map((l) => (
              <button key={l.id} type="button" aria-pressed={layer === l.id} className={layer === l.id ? "on" : ""} onClick={() => setLayer(l.id)}>
                {l.label}
              </button>
            ))}
          </div>
          <div className="map-legend">
            <span><i className="legend-dot" />Circle area: {layer === "late" ? "delay from late starts" : "delay created"}</span>
            {layer === "knock" && <span><i className="legend-ring" />Knock-on incident</span>}
          </div>
        </div>

        <LazyDelayMap
          hotspots={hotspots.data ?? []}
          incidents={layer === "knock" ? incidents.data ?? [] : []}
          metric={layer === "late" ? "late_start_min" : "delay_min"}
          selected={selected}
          onSelect={(stanox) => setSelected(stanox)}
          ripple={ripple}
        />

        <div className="replay">
          <div className="replay-head">
            <div className="replay-controls">
              <button type="button" className="play" aria-label={playing ? "Pause replay" : "Replay the day hour by hour"} onClick={() => setPlaying((p) => !p)}>
                {playing ? (
                  <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden="true"><rect x="3.5" y="2.5" width="3" height="11" fill="#14171B" /><rect x="9.5" y="2.5" width="3" height="11" fill="#14171B" /></svg>
                ) : (
                  <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden="true"><path d="M4 2.5 L13 8 L4 13.5 Z" fill="#14171B" /></svg>
                )}
              </button>
              <div>
                <p className="small dim">{pulse.data ? `Replaying ${dayLabel(pulse.data.day)}` : "Loading…"}</p>
                <p className="mono replay-now">{hour === null ? "Whole day" : hourRange(hour)} · {num(shownTotal)} min created</p>
              </div>
            </div>
            {hour !== null && (
              <button type="button" className="link-button on-dark" onClick={() => { setHour(null); setPlaying(false); }}>
                Show whole day
              </button>
            )}
          </div>
          <div className="replay-bars">
            {hours.map((h) => (
              <button
                key={h.hour}
                type="button"
                aria-label={`${hourRange(h.hour)}: ${num(h.delay_min)} minutes`}
                aria-pressed={hour === h.hour}
                className={hour === h.hour ? "on" : ""}
                style={{ height: Math.max(3, Math.round((42 * h.delay_min) / maxHour)) }}
                onClick={() => { setHour(h.hour); setPlaying(false); }}
              />
            ))}
          </div>
          <div className="replay-axis mono"><span>00</span><span>06</span><span>12</span><span>18</span><span>23</span></div>
        </div>
      </section>

      <aside className="map-side" aria-label="Details">
        {s ? (
          <section className="station">
            <p className="eyebrow">Station{s.crs ? ` · ${s.crs}` : ""}</p>
            <h2>{placeName(s.name)}</h2>
            <p className="small muted">{s.rank ? `#${s.rank} for delay created on ${dayLabel(s.day)}` : "No delay created here this day"}</p>
            <div className="stat-grid">
              <div><p>Delay created</p><p className="stat">{num(s.delay_created_min)}<span> min</span></p></div>
              <div><p>Trains delayed</p><p className="stat">{num(s.trains_delayed)}</p></div>
              <div><p>Late starts</p><p className="stat">{pctText(s.late_start_share_pct)}</p></div>
            </div>
            {s.incidents.length > 0 && (
              <div className="station-incidents">
                <p className="small strong">Knock-on incidents here</p>
                {s.incidents.map((i) => (
                  <button key={i.cluster_start} type="button" className="incident-button" onClick={() => setRipple(i)}>
                    <span className="mono">{clock(i.cluster_start)}</span>
                    <span>started by <span className="mono strong">{i.primary_headcode}</span></span>
                    <span className="delay-text strong">{num(i.reactionary_delay_min)} min</span>
                  </button>
                ))}
              </div>
            )}
          </section>
        ) : (
          <section className="station empty">
            <h2>Click a circle</h2>
            <p className="small muted">See that station's day: delay created, late starts and its knock-on incidents.</p>
          </section>
        )}

        {ripple ? (
          <Ripple incident={ripple} onClose={() => setRipple(null)} />
        ) : (
          <section className="incident-list">
            <h3>Biggest knock-on incidents</h3>
            {(incidents.data ?? []).slice(0, 6).map((i) => (
              <button key={`${i.stanox}-${i.cluster_start}`} type="button" className="incident-button" onClick={() => { setRipple(i); if (i.on_map) setSelected(i.stanox); }}>
                <span className="strong">{placeName(i.name)}</span>
                <span className="mono">{clock(i.cluster_start)}</span>
                <span className="delay-text strong">{num(i.reactionary_delay_min)} min</span>
              </button>
            ))}
          </section>
        )}

        {unmapped.length > 0 && (
          <section className="unmapped">
            <h3>Not on the map</h3>
            <p className="small muted">Junctions and yards have no public coordinates. The largest {hour === null ? "today" : "this hour"}:</p>
            {unmapped.map((h) => (
              <div key={h.stanox} className="unmapped-row">
                <span>{placeName(h.name)}</span>
                <span className="strong">{num(h.delay_min)} min</span>
              </div>
            ))}
          </section>
        )}
        <p className="small muted note">Knock-on delay is inferred from train reports: trains losing time at the same place while an incident is open. It is a lower bound next to official attribution.</p>
      </aside>
    </main>
  );
}
