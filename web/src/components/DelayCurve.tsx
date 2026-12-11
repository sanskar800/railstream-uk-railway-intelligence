import type { JourneyStop } from "../api";
import { clock, placeName } from "../format";

const W = 760;
const H = 220;
const PAD = { left: 40, right: 16, top: 18, bottom: 28 };

const ms = (iso: string) => Date.parse(iso);

/** Lateness at every report along the journey (working timetable), losses of 3+ min in
 *  orange, recoveries in blue, and the passenger's station marked. */
export function DelayCurve({ stops, until }: { stops: JourneyStop[]; until?: number }) {
  if (stops.length < 2) return null;
  const t0 = ms(stops[0].actual);
  const t1 = Math.max(t0 + 60_000, ms(stops[stops.length - 1].actual));
  const delays = stops.map((s) => s.delay_min);
  const lo = Math.min(0, ...delays);
  const hi = Math.max(5, ...delays);
  const x = (iso: string) => PAD.left + ((ms(iso) - t0) / (t1 - t0)) * (W - PAD.left - PAD.right);
  const y = (d: number) => PAD.top + ((hi - d) / (hi - lo)) * (H - PAD.top - PAD.bottom);
  // A step line: lateness holds until the next report changes it.
  let path = `M ${x(stops[0].actual)} ${y(stops[0].delay_min)}`;
  for (let i = 1; i < stops.length; i++) {
    path += ` H ${x(stops[i].actual)} V ${y(stops[i].delay_min)}`;
  }
  const ticks = [...(lo <= -3 ? [lo] : []), 0, Math.round(hi / 2), hi].filter((v, i, a) => a.indexOf(v) === i);
  const chosen = stops.find((s) => s.seq === until);
  // Whole hours (UK time is a whole number of hours from UTC, so UTC hour marks are UK hour marks).
  const firstHour = Math.ceil(t0 / 3_600_000) * 3_600_000;
  const step = t1 - t0 > 8 * 3_600_000 ? 2 * 3_600_000 : 3_600_000;
  const hours = Array.from({ length: Math.max(0, Math.floor((t1 - firstHour) / step) + 1) }, (_, i) => firstHour + i * step);

  return (
    <svg className="delay-curve" viewBox={`0 0 ${W} ${H}`} role="img" aria-label="Minutes late at each report along the journey">
      {ticks.map((v) => (
        <g key={v}>
          <line x1={PAD.left} x2={W - PAD.right} y1={y(v)} y2={y(v)} className={v === 0 ? "zero" : "grid"} />
          <text x={PAD.left - 6} y={y(v) + 4} textAnchor="end" className="tick">{v}</text>
        </g>
      ))}
      {hours.map((h) => (
        <text key={h} x={PAD.left + ((h - t0) / (t1 - t0)) * (W - PAD.left - PAD.right)} y={H - 8} textAnchor="middle" className="tick">
          {clock(new Date(h).toISOString())}
        </text>
      ))}
      {chosen && <line x1={x(chosen.actual)} x2={x(chosen.actual)} y1={PAD.top} y2={H - PAD.bottom} className="chosen" />}
      <path d={path} className="curve" />
      {stops.filter((s) => s.recovered_min > 0).map((s) => (
        <circle key={`r${s.seq}`} cx={x(s.actual)} cy={y(s.delay_min)} r={4.5} className="recovery">
          <title>{`${placeName(s.name)} ${clock(s.actual)}: made back ${s.recovered_min} min`}</title>
        </circle>
      ))}
      {stops.filter((s) => s.gained_min > 0).map((s) => (
        <g key={`g${s.seq}`}>
          <circle cx={x(s.actual)} cy={y(s.delay_min)} r={Math.min(10, 4 + s.gained_min / 3)} className="loss">
            <title>{`${placeName(s.name)} ${clock(s.actual)}: lost ${s.gained_min} min`}</title>
          </circle>
          {s.gained_min >= 5 && (
            <text x={x(s.actual)} y={y(s.delay_min) - 12} textAnchor="middle" className="loss-label">+{s.gained_min}</text>
          )}
        </g>
      ))}
    </svg>
  );
}
