// Formatting shared by every screen: numbers, times, place names and the delay colour scale.

export const num = (value: number | null | undefined): string =>
  value === null || value === undefined ? "–" : Math.round(value).toLocaleString("en-GB");

export const pctText = (value: number | null | undefined): string =>
  value === null || value === undefined ? "–" : `${value.toFixed(1)}%`;

const WEEKDAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

/** "Wed 18 Nov 2026" for a YYYY-MM-DD day. Fixed names: browsers' locale data differs
 *  ("Wed, 18 Nov", "Sept"), and every view should read the same. */
export function dayLabel(day: string): string {
  const d = new Date(`${day}T12:00:00Z`);
  return `${WEEKDAYS[d.getUTCDay()]} ${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
}

/** "16:57" from an ISO timestamp, in UK local time. */
export const clock = (iso: string): string =>
  new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`).toLocaleTimeString("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    timeZone: "Europe/London",
  });

export const hourRange = (hour: number): string =>
  `${String(hour).padStart(2, "0")}:00–${String((hour + 1) % 24).padStart(2, "0")}:00`;

/** TRUST names are upper case ("BIRMINGHAM NEW STREET"): show them as people write them. */
export function placeName(name: string): string {
  const small = new Set(["on", "upon", "in", "of", "the", "and", "by", "le", "de"]);
  return name
    .toLowerCase()
    .split(/(\s+|-|\(|\))/)
    .map((word, i) => (i > 0 && small.has(word) ? word : word.charAt(0).toUpperCase() + word.slice(1)))
    .join("")
    .replace(/\bJn\b\.?/g, "Junction")
    .replace(/'S\b/g, "'s");
}

/** Colour for minutes late: blue under 5, amber to 24, deep orange from 25 (colour-blind safe). */
export function delayColour(minutes: number): string {
  if (minutes < 5) return "#1d4ed8";
  if (minutes < 25) return "#b45309";
  return "#c2410c";
}

/** The UK local date (YYYY-MM-DD) of an ISO timestamp: an incident's day. */
export const localDay = (iso: string): string =>
  new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`).toLocaleDateString("en-CA", { timeZone: "Europe/London" });

/** "1 h 56 min" / "35 min" between two ISO timestamps. */
export function duration(fromIso: string, toIso: string): string {
  const minutes = Math.round((Date.parse(toIso) - Date.parse(fromIso)) / 60000);
  return minutes >= 60 ? `${Math.floor(minutes / 60)} h ${minutes % 60} min` : `${minutes} min`;
}
