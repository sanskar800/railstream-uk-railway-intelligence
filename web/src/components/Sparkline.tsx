/** A small daily trend line; days without data are gaps, and the ranked period is shaded. */
export function Sparkline({
  values,
  highlightLast = 0,
  floor,
  label,
}: {
  values: (number | null)[];
  highlightLast?: number;
  floor?: number; // fixed bottom of the scale (0 for minutes); otherwise the data's minimum
  label: string;
}) {
  const W = 132;
  const H = 32;
  const present = values.filter((v): v is number => v !== null);
  if (present.length === 0) return <span className="muted small">no data</span>;
  const lo = floor ?? Math.min(...present);
  const hi = Math.max(...present, lo + 1);
  const x = (i: number) => 2 + (i / Math.max(1, values.length - 1)) * (W - 4);
  const y = (v: number) => H - 3 - ((v - lo) / (hi - lo)) * (H - 6);
  const segments: string[] = [];
  let current = "";
  values.forEach((v, i) => {
    if (v === null) {
      if (current) segments.push(current);
      current = "";
    } else {
      current += `${current ? " L" : "M"} ${x(i).toFixed(1)} ${y(v).toFixed(1)}`;
    }
  });
  if (current) segments.push(current);
  const last = values.length - 1;
  const lastValue = values[last];
  return (
    <svg className="sparkline" width={W} height={H} viewBox={`0 0 ${W} ${H}`} role="img" aria-label={label}>
      {highlightLast > 0 && (
        <rect x={x(last - highlightLast + 1) - 2} y={0} width={W - x(last - highlightLast + 1) + 2} height={H} className="spark-period" />
      )}
      {segments.map((d, i) => <path key={i} d={d} className="spark-line" />)}
      {lastValue !== null && <circle cx={x(last)} cy={y(lastValue)} r={2.5} className="spark-dot" />}
    </svg>
  );
}
