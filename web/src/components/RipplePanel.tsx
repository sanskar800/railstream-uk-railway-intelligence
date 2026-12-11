import { useEffect, useMemo, useRef } from "react";
import { Link } from "react-router-dom";

import type { IncidentDetail, LinkedIncident } from "../api";
import { clock, duration, num, placeName } from "../format";
import { clockAt, firedCount, landedDelay, laterIncidents, type Timeline } from "../ripple";
import "./ripple-panel.css";

function lateText(minutes: number): string {
  if (minutes >= 3) return `${minutes} min late`;
  if (minutes <= -3) return `${-minutes} min early`;
  return "on time";
}

function LinkButton({ incident, note, onOpen }: { incident: LinkedIncident; note: string; onOpen: (i: LinkedIncident) => void }) {
  return (
    <button type="button" className="chain-link" onClick={() => onOpen(incident)}>
      <span className="mono">{clock(incident.cluster_start)}</span>
      <span>
        <span className="strong">{placeName(incident.name)}</span>
        <span className="small muted"> · {note}</span>
      </span>
      <span aria-hidden="true">›</span>
    </button>
  );
}

/** The incident replay, told in words next to the map: every train in order, where each one
 *  carried its delay, and the incidents the disruption came from and went on to. */
export function RipplePanel({
  detail,
  timeline,
  elapsed,
  playing,
  onPlay,
  onSeek,
  onOpen,
  onClose,
}: {
  detail: IncidentDetail;
  timeline: Timeline;
  elapsed: number;
  playing: boolean;
  onPlay: () => void;
  onSeek: (elapsed: number) => void;
  onOpen: (incident: LinkedIncident) => void;
  onClose: () => void;
}) {
  const fired = firedCount(timeline, elapsed);
  const list = useRef<HTMLOListElement>(null);
  const current = useRef<HTMLLIElement>(null);
  const done = elapsed >= timeline.total;

  // Keep the latest train in view while the replay runs (inside the list, not the page).
  useEffect(() => {
    const box = list.current;
    const item = current.current;
    if (!box || !item || !playing) return;
    const top = item.offsetTop - box.offsetTop;
    if (top < box.scrollTop || top + item.offsetHeight > box.scrollTop + box.clientHeight) {
      box.scrollTop = top - box.clientHeight / 2;
    }
  }, [fired, playing]);

  const cameFrom = useMemo(() => {
    const seen = new Map<string, { incident: LinkedIncident; trains: string[] }>();
    for (const e of detail.events) {
      const from = e.came_from;
      if (!from) continue;
      const key = `${from.stanox}@${from.cluster_start}`;
      const entry = seen.get(key) ?? { incident: from, trains: [] };
      if (!entry.trains.includes(e.headcode)) entry.trains.push(e.headcode);
      seen.set(key, entry);
    }
    return [...seen.values()].sort((a, b) => Date.parse(b.incident.time) - Date.parse(a.incident.time));
  }, [detail]);
  const wentOnTo = useMemo(() => laterIncidents(detail), [detail]);
  const primary = detail.events[0];
  const s = detail.spread;

  return (
    <section className="ripple" aria-label="Incident replay">
      <div className="ripple-head">
        <div>
          <p className="eyebrow">Incident replay</p>
          <h3>{placeName(detail.name)}</h3>
          <p className="small muted mono">
            {clock(detail.cluster_start)}–{clock(detail.cluster_end)} · {duration(detail.cluster_start, detail.cluster_end)}
          </p>
        </div>
        <button type="button" className="link-button" onClick={onClose}>Close</button>
      </div>

      <p className="story">
        <span className="mono strong">{detail.primary_headcode}</span> lost {num(detail.primary_delay_min)} min here at{" "}
        {clock(detail.cluster_start)}. While the incident stayed open,{" "}
        <span className="strong">{num(detail.reactionary_trains)} more trains</span> lost time at the same place:{" "}
        <span className="strong delay-text">{num(detail.reactionary_delay_min)} min</span> of knock-on delay.
      </p>
      <p className="story">
        The delayed trains carried it on to <span className="strong">{num(s.places_reached)} places</span>;{" "}
        {num(s.late_at_last_report)} of {num(s.trains)} were still 3+ min late at their last report
        {s.trains_in_later_incidents > 0 && <>, and {num(s.trains_in_later_incidents)} were caught up in later incidents elsewhere</>}.
      </p>

      <div className="ripple-controls">
        <button type="button" className="play small-play" aria-label={playing ? "Pause the replay" : done ? "Replay again" : "Play the replay"} onClick={onPlay}>
          {playing ? (
            <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true"><rect x="3.5" y="2.5" width="3" height="11" fill="#14171B" /><rect x="9.5" y="2.5" width="3" height="11" fill="#14171B" /></svg>
          ) : (
            <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true"><path d="M4 2.5 L13 8 L4 13.5 Z" fill="#14171B" /></svg>
          )}
        </button>
        <input
          type="range"
          min={0}
          max={Math.round(timeline.total)}
          value={Math.round(Math.min(elapsed, timeline.total))}
          onChange={(e) => onSeek(Number(e.target.value))}
          aria-label="Replay position"
        />
        <span className="mono strong replay-clock">{clock(clockAt(timeline, elapsed))}</span>
      </div>

      <ol className="ripple-events" ref={list}>
        {detail.events.map((e, i) => {
          const isCurrent = i === fired - 1;
          const late = landedDelay(e);
          const moved = e.went_to.stanox !== detail.stanox;
          return (
            <li key={e.seq} ref={isCurrent ? current : undefined} className={`${i < fired ? "fired" : ""} ${isCurrent ? "current" : ""}`}>
              <span className="mono">{clock(e.time)}</span>
              <i className={e.seq === 1 ? "tl-dot primary" : "tl-dot ring"} />
              <p>
                <Link
                  className="mono strong train-link"
                  to={{ pathname: "/journeys", search: `?day=${detail.day}&headcode=${e.headcode}&train=${e.train_id}` }}
                  title="Why was this train late?"
                >
                  {e.headcode}
                </Link>
                {e.operator && <span className="muted"> {e.operator}</span>}{" "}
                <span className="delay-text strong">+{e.gain_min} min</span>
                {e.seq === 1 && <span className="tag">opened it</span>}
                {e.seq !== 1 && e.is_primary_train && <span className="tag">again</span>}
                <br />
                <span className="small muted">
                  {moved ? <>→ {placeName(e.went_to.name)} {clock(e.went_to.time)}, {lateText(late)}</> : <>last seen here, {lateText(late)}</>}
                  {!e.is_passenger && " · not a passenger train"}
                </span>
              </p>
            </li>
          );
        })}
      </ol>

      {(cameFrom.length > 0 || wentOnTo.length > 0) && (
        <div className="chain">
          {cameFrom.length > 0 && (
            <div>
              <p className="small strong">Where it came from</p>
              <p className="small muted">
                {primary?.came_from ? `${primary.headcode}, which opened this incident, had already lost time earlier.` : "Trains that arrived here already delayed by an earlier incident."}
              </p>
              {cameFrom.slice(0, 4).map((c) => (
                <LinkButton key={`${c.incident.stanox}@${c.incident.cluster_start}`} incident={c.incident} note={c.trains.join(", ")} onOpen={onOpen} />
              ))}
            </div>
          )}
          {wentOnTo.length > 0 && (
            <div>
              <p className="small strong">Where it went next</p>
              <p className="small muted">Later incidents these trains were caught up in.</p>
              {wentOnTo.slice(0, 5).map((w) => (
                <LinkButton key={`${w.incident.stanox}@${w.incident.cluster_start}`} incident={w.incident} note={w.trains.join(", ")} onOpen={onOpen} />
              ))}
            </div>
          )}
        </div>
      )}

      {!detail.on_map && <p className="small muted">This location has no public coordinates, so the replay is shown here but not drawn on the map.</p>}
      <p className="small muted note">
        Inferred from train reports, not official attribution: trains losing 3+ min at the same place while an incident is open, then the same trains followed along their journeys.
      </p>
    </section>
  );
}
