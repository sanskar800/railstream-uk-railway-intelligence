import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";

import { api } from "../api";
import { LazyDelayMap } from "../components/LazyDelayMap";
import { RipplePanel } from "../components/RipplePanel";
import { useDay } from "../day";
import { clock, dayLabel, hourRange, localDay, num, pctText, placeName } from "../format";
import { timeline as replayTimeline } from "../ripple";
import { useApi } from "../useApi";
import { useReplayClock } from "../useReplayClock";
import "./map-page.css";

type Layer = "delay" | "late" | "knock";
const LAYERS: { id: Layer; label: string }[] = [
  { id: "delay", label: "Delay created" },
  { id: "late", label: "Late starts" },
  { id: "knock", label: "Knock-on" },
];
const PLAY_STEP_MS = 1500;

export function MapPage() {
  const [day] = useDay();
  const [layer, setLayer] = useState<Layer>("delay");
  const [hour, setHour] = useState<number | null>(null);
  const [playing, setPlaying] = useState(false);
  const [selected, setSelected] = useState<string | undefined>();
  // The incident being replayed lives in the URL (?incident=STANOX@start), so it can be shared.
  const [params, setParams] = useSearchParams();
  const incidentParam = params.get("incident");
  const incidentKey = useMemo(() => {
    const at = incidentParam?.indexOf("@") ?? -1;
    return incidentParam && at > 0 ? { stanox: incidentParam.slice(0, at), start: incidentParam.slice(at + 1) } : null;
  }, [incidentParam]);
  const openIncident = (stanox: string, start: string) => {
    const next = new URLSearchParams(params);
    next.set("incident", `${stanox}@${start}`);
    const day = localDay(start);
    if (params.get("day") && params.get("day") !== day) next.set("day", day); // a link across midnight
    setParams(next);
  };
  const closeIncident = () => {
    const next = new URLSearchParams(params);
    next.delete("incident");
    setParams(next);
  };

  const pulse = useApi(() => api.pulse(day), [day]);
  const hotspots = useApi(() => api.hotspots(day, hour ?? undefined, 100), [day, hour]);
  const incidents = useApi(() => api.incidents(day, 12), [day]);
  const incident = useApi(
    () => (incidentKey ? api.incident(incidentKey.stanox, incidentKey.start) : Promise.resolve(undefined)),
    [incidentKey?.stanox, incidentKey?.start],
  );
  const detail = incidentKey ? incident.data : undefined;
  const timeline = useMemo(() => (detail ? replayTimeline(detail) : undefined), [detail]);
  const clockState = useReplayClock(timeline?.total, detail);
  const replay = useMemo(
    () => (detail && timeline ? { detail, timeline, elapsed: clockState.elapsed } : null),
    [detail, timeline, clockState.elapsed],
  );
  const station = useApi(
    () => (selected ? api.station(selected, day) : Promise.resolve(undefined)),
    [selected, day],
  );

  useEffect(() => {
    setHour(null);
    setSelected(undefined);
    setPlaying(false);
    // A replay from another day no longer belongs on this one.
    if (day && incidentKey && localDay(incidentKey.start) !== day) closeIncident();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [day]);

  // The day replay and an incident replay never run together.
  useEffect(() => {
    if (clockState.playing) setPlaying(false);
  }, [clockState.playing]);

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
          replay={replay}
        />

        <div className="replay">
          <div className="replay-head">
            <div className="replay-controls">
              <button type="button" className="play" aria-label={playing ? "Pause replay" : "Replay the day hour by hour"} onClick={() => { if (clockState.playing) clockState.toggle(); setPlaying((p) => !p); }}>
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
                  <button key={i.cluster_start} type="button" className="incident-button" onClick={() => openIncident(i.stanox, i.cluster_start)}>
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

        {incidentKey && incident.error ? (
          <section className="ripple">
            <p className="small">This incident could not be loaded ({incident.error}).</p>
            <button type="button" className="link-button" onClick={closeIncident}>Close</button>
          </section>
        ) : incidentKey && !(detail && timeline) ? (
          <section className="ripple"><p className="small muted">Loading the incident…</p></section>
        ) : detail && timeline ? (
          <RipplePanel
            detail={detail}
            timeline={timeline}
            elapsed={clockState.elapsed}
            playing={clockState.playing}
            onPlay={clockState.toggle}
            onSeek={clockState.seek}
            onOpen={(i) => openIncident(i.stanox, i.cluster_start)}
            onClose={closeIncident}
          />
        ) : (
          <section className="incident-list">
            <h3>Biggest knock-on incidents</h3>
            {(incidents.data ?? []).slice(0, 6).map((i) => (
              <button key={`${i.stanox}-${i.cluster_start}`} type="button" className="incident-button" onClick={() => { openIncident(i.stanox, i.cluster_start); if (i.on_map) setSelected(i.stanox); }}>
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
