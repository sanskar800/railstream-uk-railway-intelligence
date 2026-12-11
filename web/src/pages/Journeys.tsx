import { useEffect, useMemo, useState, type FormEvent } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { api, type Journey, type JourneyLoss, type JourneyStop } from "../api";
import { DelayCurve } from "../components/DelayCurve";
import { LazyDelayMap } from "../components/LazyDelayMap";
import { useDay } from "../day";
import { clock, dayLabel, delayColour, num, placeName } from "../format";
import { alightingStops, biggestLoss, breakdownTo, defaultStop, repayBand, type Breakdown } from "../journey";
import { useApi } from "../useApi";
import "./journeys.css";

const HEADCODE = /^[0-9][A-Za-z][0-9]{2}$/;

function lateness(minutes: number): string {
  if (minutes >= 1) return `${minutes} min late`;
  if (minutes <= -1) return `${-minutes} min early`;
  return "on time";
}

function RippleLink({ day, loss }: { day: string; loss: JourneyLoss }) {
  if (!loss.incident) return null;
  const incident = `${loss.incident.stanox}@${loss.incident.cluster_start}`;
  return (
    <Link className="ripple-link" to={{ pathname: "/map", search: `?day=${day}&incident=${encodeURIComponent(incident)}` }}>
      Watch this incident
    </Link>
  );
}

/** One sentence per loss, from the incident it belongs to (an inference from train reports). */
function LossLine({ day, loss }: { day: string; loss: JourneyLoss }) {
  const place = placeName(loss.name);
  const i = loss.incident;
  const what = (
    <>
      At <strong>{place}</strong> ({clock(loss.time)}) it lost <strong className="delay-text">{loss.gain_min} min</strong>.
    </>
  );
  if (!i) {
    return <li>{what} {loss.in_gold ? "" : "This is not in the incident records yet (they update every 15 minutes)."}</li>;
  }
  if (i.role === "caught") {
    return (
      <li>
        {what} Trouble had already started there: at {clock(i.cluster_start)} train <span className="mono strong">{i.primary_headcode}</span> lost{" "}
        {i.primary_gain_min} min, and {num(i.trains)} trains lost time at {place} while it lasted. <RippleLink day={day} loss={loss} />
      </li>
    );
  }
  if (i.role === "started_earlier") {
    return <li>{what} It was still caught in the incident it had started there earlier. <RippleLink day={day} loss={loss} /></li>;
  }
  return (
    <li>
      {what} It was the <strong>first</strong> train to lose time there
      {i.trains > 1 ? <>; {num(i.trains - 1)} more trains then lost {num(i.knock_on_min)} min at {place} behind it.</> : ", and no other train was held up."}{" "}
      {i.trains > 1 && <RippleLink day={day} loss={loss} />}
    </li>
  );
}

function InShort({ j, b, stop }: { j: Journey; b: Breakdown; stop: JourneyStop }) {
  const late = stop.public_delay_min ?? stop.delay_min;
  if (late < 3) return <p className="in-short">In short: it was {lateness(late)} at {placeName(stop.name)}.</p>;
  const top = biggestLoss(b);
  if (!top || top.gain_min < late / 3) {
    return <p className="in-short">In short: no single big hold-up. The delay built up a few minutes at a time along the way.</p>;
  }
  const where = placeName(top.name);
  if (top.late_start) return <p className="in-short">In short: most of it came from leaving {placeName(j.origin.name)} late.</p>;
  if (top.incident?.role === "caught") {
    return (
      <p className="in-short">
        In short: most of it came from {where}, where it was held up by trouble that began when{" "}
        <span className="mono">{top.incident.primary_headcode}</span> lost time at {clock(top.incident.cluster_start)}.
      </p>
    );
  }
  if (top.incident) return <p className="in-short">In short: most of it came from {where}, where it was the first train to lose time.</p>;
  return <p className="in-short">In short: most of it came from {where}.</p>;
}

function Story({ j, stop }: { j: Journey; stop: JourneyStop }) {
  const b = breakdownTo(j, stop);
  const origin = placeName(j.origin.name);
  const smallSteps = b.smallSteps;
  return (
    <section className="card story-card" aria-label="Why it was late">
      <h2>Why was it late?</h2>
      <InShort j={j} b={b} stop={stop} />
      <ol className="story-list">
        <li>
          {j.starts_with_departure ? (
            b.startDelay >= 3 ? (
              <>It left <strong>{origin}</strong> <strong className="delay-text">{b.startDelay} min late</strong> ({clock(j.origin.actual)}).{" "}
                {b.lateStart?.incident && b.lateStart.incident.trains > 1 && <>{num(b.lateStart.incident.trains - 1)} more trains then lost time at {origin}.</>}</>
            ) : (
              <>It left <strong>{origin}</strong> {lateness(b.startDelay)} ({clock(j.origin.actual)}).</>
            )
          ) : (
            <>It was first reported at <strong>{origin}</strong>, already {lateness(b.startDelay)}.</>
          )}
        </li>
        {b.losses.map((loss) => <LossLine key={loss.seq} day={j.day} loss={loss} />)}
        {b.recovered > 0 && (
          <li>
            It made back <strong className="on-time-text">{b.recovered} min</strong> ({b.recoveries.map((r) => `${placeName(r.name)} ${r.recovered_min}`).join(", ")}).
          </li>
        )}
        {smallSteps !== 0 && (
          <li>
            {smallSteps > 0
              ? <>The other <strong>{smallSteps} min</strong> built up in small steps of 1–2 minutes at many places, too small to call a hold-up.</>
              : <>Small steps of 1–2 minutes won back another <strong>{-smallSteps} min</strong>.</>}
          </li>
        )}
        <li>
          That makes <strong>{lateness(b.finalDelay)}</strong> at {placeName(stop.name)} against the working timetable that every report is measured
          on{stop.public_delay_min !== null && stop.public_delay_min !== b.finalDelay && (
            <>; against the public timetable passengers see, it was <strong>{lateness(stop.public_delay_min)}</strong></>
          )}.
        </li>
      </ol>
      <p className="small muted">
        Inferred from train reports, not official delay attribution: losses of 3+ minutes are matched to incidents (trains losing time at the
        same place while an incident is open); the cause behind an incident is not in the data.
      </p>
    </section>
  );
}

function Headline({ j, stop, onStop }: { j: Journey; stop: JourneyStop; onStop: (seq: number) => void }) {
  const choices = alightingStops(j);
  const late = stop.public_delay_min ?? stop.delay_min;
  const band = repayBand(stop.public_delay_min);
  return (
    <section className="card headline-card">
      <p className="eyebrow">
        <span className="mono">{j.headcode}</span> · {j.operator ?? "Unknown operator"} · {dayLabel(j.day)}
      </p>
      <h1 className="journey-title">{placeName(j.origin.name)} → {placeName(j.last_report.name)}</h1>
      <div className="headline-row">
        <div>
          <p className="headline-late" style={{ color: late >= 3 ? delayColour(late) : "var(--on-time)" }}>{lateness(late)}</p>
          <p className="small muted">
            at {placeName(stop.name)}: arrived {clock(stop.actual)}
            {stop.public && <>, due {clock(stop.public)}</>}
          </p>
        </div>
        {choices.length > 1 && (
          <label className="stop-picker">
            Your station
            <select value={stop.seq} onChange={(e) => onStop(Number(e.target.value))}>
              {choices.map((s) => <option key={s.seq} value={s.seq}>{placeName(s.name)}</option>)}
            </select>
          </label>
        )}
      </div>
      <div className={band ? "repay due" : "repay"}>
        {band ? (
          <>
            <strong>Delay Repay band: {band.label}.</strong> Most operators pay from 15 or 30 minutes late; check {j.operator ?? "the operator"}'s
            terms and claim with them.
          </>
        ) : stop.public_delay_min !== null ? (
          <>Under 15 minutes late at this station: usually no Delay Repay.</>
        ) : (
          <>No public timetable at this report, so no Delay Repay estimate.</>
        )}
        <span className="small muted"> Unofficial estimate.</span>
      </div>
    </section>
  );
}

function JourneyView({ trainId, day }: { trainId: string; day?: string }) {
  const journey = useApi(() => api.journey(trainId, day), [trainId, day]);
  const [stopSeq, setStopSeq] = useState<number | undefined>();
  useEffect(() => setStopSeq(undefined), [trainId, day]);
  const j = journey.data;
  const stop = useMemo(() => (j ? j.stops.find((s) => s.seq === stopSeq) ?? defaultStop(j) ?? j.last_report : undefined), [j, stopSeq]);

  if (journey.error) return <p className="error">This journey could not be loaded ({journey.error}).</p>;
  if (!j || !stop) return <div className="card"><p className="muted">Loading the journey…</p></div>;
  return (
    <div className="journey">
      <div className="journey-main">
        <Headline j={j} stop={stop} onStop={setStopSeq} />
        <Story j={j} stop={stop} />
      </div>
      <div className="journey-side">
        <section className="card map-card">
          <h2>The route, coloured by lateness</h2>
          <LazyDelayMap hotspots={[]} route={{ stops: j.stops, until: stop.seq }} />
          <p className="map-note">Blue under 5 min late, amber to 24, orange 25+ · orange circles: 3+ min lost · junctions without public coordinates are skipped</p>
        </section>
        <section className="card">
          <h2>Minutes late along the way</h2>
          <DelayCurve stops={j.stops} until={stop.seq} />
          <p className="small muted">Working timetable, at every report ({num(j.stops.length)}), including passing points.</p>
        </section>
        <details className="card stops-table">
          <summary>All {num(j.stops.length)} reports</summary>
          <table>
            <thead><tr><th>Place</th><th>Event</th><th>Due</th><th>Actual</th><th>Late</th><th>Change</th></tr></thead>
            <tbody>
              {j.stops.map((s) => (
                <tr key={s.seq} className={s.seq === stop.seq ? "chosen" : ""}>
                  <td>{placeName(s.name)}</td>
                  <td className="small">{s.event === "ARRIVAL" ? "arr" : "dep"}</td>
                  <td className="mono">{clock(s.public ?? s.planned)}{s.public ? "" : "*"}</td>
                  <td className="mono">{clock(s.actual)}</td>
                  <td className="mono">{s.delay_min}</td>
                  <td className={`mono ${s.gained_min ? "delay-text strong" : s.recovered_min ? "on-time-text strong" : "muted"}`}>
                    {s.gained_min ? `+${s.gained_min}` : s.recovered_min ? `−${s.recovered_min}` : ""}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="small muted">* working timetable time (no public time at this point). Late: minutes against the working timetable.</p>
        </details>
      </div>
    </div>
  );
}

export function Journeys() {
  const [day] = useDay();
  const [params, setParams] = useSearchParams();
  const trainId = params.get("train") ?? undefined;
  const headcode = params.get("headcode") ?? "";
  const [input, setInput] = useState(headcode);
  useEffect(() => setInput(headcode), [headcode]);

  const candidates = useApi(
    () => (HEADCODE.test(headcode) ? api.journeys(headcode, day) : Promise.resolve(undefined)),
    [headcode, day],
  );
  // The choices are few: load their journeys now, so choosing one is instant (server cache).
  useEffect(() => {
    for (const c of (candidates.data ?? []).slice(0, 4)) api.journey(c.train_id, day).catch(() => undefined);
  }, [candidates.data, day]);

  const update = (changes: Record<string, string | undefined>) => {
    const next = new URLSearchParams(params);
    for (const [k, v] of Object.entries(changes)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    setParams(next);
  };
  const submit = (e: FormEvent) => {
    e.preventDefault();
    update({ headcode: input.trim().toUpperCase(), train: undefined });
  };
  const valid = HEADCODE.test(input.trim());

  return (
    <main className="page journeys-page">
      <section className="journeys-head">
        <div>
          <p className="eyebrow">Journeys</p>
          <h1 className="title">Why was my train late?</h1>
          <p className="muted">Enter the train's code (four characters such as 1Y07, shown on departure boards and journey planners) and pick the day at the top.</p>
        </div>
        <form className="search" onSubmit={submit}>
          <input
            aria-label="Train code"
            placeholder="1Y07"
            value={input}
            maxLength={4}
            onChange={(e) => setInput(e.target.value)}
            className="mono"
          />
          <button type="submit" disabled={!valid}>Find train</button>
        </form>
      </section>

      {headcode && !trainId && (
        <section className="card">
          {candidates.loading && <p className="muted">Looking for {headcode}…</p>}
          {candidates.error && <p className="error">{candidates.error}</p>}
          {candidates.data && candidates.data.length === 0 && <p className="muted">No train ran as {headcode} on this day.</p>}
          {candidates.data && candidates.data.length > 0 && (
            <>
              <h2 className="list-title">{candidates.data.length === 1 ? "One train" : `${candidates.data.length} trains`} ran as {headcode}</h2>
              <div className="candidates">
                {candidates.data.map((c) => (
                  <button key={c.train_id} type="button" className="candidate" onClick={() => update({ train: c.train_id })}>
                    <span className="mono strong">{clock(c.origin.time)}</span>
                    <span>
                      <strong>{placeName(c.origin.name)} → {placeName(c.destination.name)}</strong>
                      <span className="small muted"> · {c.operator ?? "operator unknown"} · last report {clock(c.destination.time)}</span>
                    </span>
                    <span aria-hidden="true">›</span>
                  </button>
                ))}
              </div>
            </>
          )}
        </section>
      )}

      {trainId && (
        <>
          {headcode && (
            <button type="button" className="link-button back" onClick={() => update({ train: undefined })}>
              ‹ All trains that ran as {headcode}
            </button>
          )}
          <JourneyView trainId={trainId} day={day} />
        </>
      )}
    </main>
  );
}
