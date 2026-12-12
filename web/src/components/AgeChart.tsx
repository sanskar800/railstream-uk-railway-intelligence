import { useState, type KeyboardEvent, type PointerEvent } from "react";

import { age } from "../status";

// One layer's age over 24 hours: a single line (no legend needed), the healthy limit as a dashed
// reference line with its name and number, and a crosshair readout. Ages differ by layer
// (seconds for the feed, minutes for gold), so each layer gets its own chart and scale.

const W = 600;
const H = 128;
const PAD = { left: 8, right: 8, top: 14, bottom: 22 };

function clock(t: number): string {
  return new Date(t * 1000).toLocaleTimeString("en-GB", { timeZone: "Europe/London", hour: "2-digit", minute: "2-digit" });
}

export function AgeChart({ label, t, values, okS }: { label: string; t: number[]; values: (number | null)[]; okS: number }) {
  const [hover, setHover] = useState<number | null>(null);
  const present = values.filter((v): v is number => v !== null);
  if (t.length < 2 || present.length === 0) {
    return (
      <figure className="age-chart">
        <figcaption>{label}</figcaption>
        <p className="muted small">No history yet: the monitor keeps 24 hours, one sample a minute.</p>
      </figure>
    );
  }

  const top = Math.max(...present, okS) * 1.15;
  const x0 = t[0];
  const span = Math.max(1, t[t.length - 1] - x0);
  const x = (time: number) => PAD.left + ((time - x0) / span) * (W - PAD.left - PAD.right);
  const y = (v: number) => H - PAD.bottom - (v / top) * (H - PAD.top - PAD.bottom);

  let path = "";
  values.forEach((v, i) => {
    if (v === null) return;
    const gap = i === 0 || values[i - 1] === null;
    path += `${gap ? "M" : " L"} ${x(t[i]).toFixed(1)} ${y(v).toFixed(1)}`;
  });

  // Ticks on whole UK hours, every 6 hours.
  const ticks = t.filter((time, i) => {
    const hour = Number(clock(time).slice(0, 2));
    return hour % 6 === 0 && clock(time).endsWith(":00") && (i === 0 || clock(t[i - 1]).slice(0, 2) !== clock(time).slice(0, 2));
  });

  const latest = [...values].reverse().find((v) => v !== null) ?? null;
  const worst = Math.max(...present);
  const over = present.filter((v) => v > okS).length;

  const pick = (event: PointerEvent<SVGSVGElement>) => {
    const box = event.currentTarget.getBoundingClientRect();
    const px = ((event.clientX - box.left) / box.width) * W;
    let best = 0;
    t.forEach((time, i) => {
      if (Math.abs(x(time) - px) < Math.abs(x(t[best]) - px)) best = i;
    });
    setHover(best);
  };
  const step = (event: KeyboardEvent<SVGSVGElement>) => {
    if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
    event.preventDefault();
    const from = hover ?? t.length - 1;
    setHover(Math.min(t.length - 1, Math.max(0, from + (event.key === "ArrowRight" ? 1 : -1))));
  };

  const h = hover;
  return (
    <figure className="age-chart">
      <figcaption>{label}</figcaption>
      <div className="age-plot">
        <svg
          viewBox={`0 0 ${W} ${H}`}
          role="img"
          aria-label={`${label}: now ${age(latest)}, worst in 24 hours ${age(worst)}. Arrow keys read the values.`}
          tabIndex={0}
          onPointerMove={pick}
          onPointerLeave={() => setHover(null)}
          onKeyDown={step}
          onBlur={() => setHover(null)}
        >
          <line className="axis" x1={PAD.left} x2={W - PAD.right} y1={H - PAD.bottom} y2={H - PAD.bottom} />
          <line className="limit" x1={PAD.left} x2={W - PAD.right} y1={y(okS)} y2={y(okS)} />
          <text className="limit-label" x={W - PAD.right} y={y(okS) - 4} textAnchor="end">
            healthy ≤ {age(okS)}
          </text>
          <path className="age-line" d={path} />
          {ticks.map((time) => (
            <text key={time} className="tick" x={x(time)} y={H - 6} textAnchor="middle">
              {clock(time)}
            </text>
          ))}
          {h !== null && (
            <>
              <line className="crosshair" x1={x(t[h])} x2={x(t[h])} y1={PAD.top} y2={H - PAD.bottom} />
              {values[h] !== null && <circle className="age-dot" cx={x(t[h])} cy={y(values[h]!)} r={4} />}
            </>
          )}
        </svg>
        {h !== null && (
          <div className="age-tip" style={{ left: `${(x(t[h]) / W) * 100}%` }}>
            <strong>{values[h] === null ? "no sample" : age(values[h])}</strong>
            <span>worst minute, {clock(t[h])}</span>
          </div>
        )}
      </div>
      <p className="muted small">
        Now {age(latest)} · worst {age(worst)} · above the healthy limit {Math.round((100 * over) / present.length)} % of the time
      </p>
    </figure>
  );
}
