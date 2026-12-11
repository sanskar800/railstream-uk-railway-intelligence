import { hourRange, num } from "../format";

export interface HourValue {
  hour: number;
  total: number;
  part: number;
}

/** 24 bars (all trains) with the passenger share inside; click a bar to select an hour. */
export function HourBars({
  hours,
  selected,
  onSelect,
  height = 150,
}: {
  hours: HourValue[];
  selected: number;
  onSelect: (hour: number) => void;
  height?: number;
}) {
  const max = Math.max(1, ...hours.map((h) => h.total));
  return (
    <div className="hour-bars" style={{ height: height + 8 }}>
      {hours.map((h) => (
        <button
          key={h.hour}
          type="button"
          className={`hour-bar${h.hour === selected ? " selected" : ""}`}
          style={{ height: Math.max(2, Math.round((height * h.total) / max)) }}
          aria-label={`${hourRange(h.hour)}: ${num(h.total)} minutes`}
          aria-pressed={h.hour === selected}
          onClick={() => onSelect(h.hour)}
        >
          <span className="hour-bar-part" style={{ height: Math.round((height * h.part) / max) }} />
        </button>
      ))}
    </div>
  );
}
