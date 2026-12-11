// The incident replay ("ripple") as pure functions of elapsed replay time, so the map, the side
// panel and the tests all agree on what has happened at any moment.
//
// Incident time is compressed into a few seconds of replay, in proportion: events that were
// close together in reality fire close together on screen. Each train's arc then grows from the
// incident to the latest place the train reported, in real (replay) time.

import type { IncidentDetail, IncidentEvent, LinkedIncident } from "./api";

export const ARC_MS = 1400; // an arc's growth from the incident to where the train got to
export const PULSE_MS = 1600; // the expanding ring when a train loses time
const TAIL_MS = ARC_MS + 400; // after the last event: let its arc land

/** Longer incidents get a longer replay, within 6–18 seconds. */
export function replayDuration(events: number): number {
  return Math.min(18000, Math.max(6000, 3000 + 300 * events));
}

export interface Timeline {
  start: number; // incident start, epoch ms
  span: number; // incident length, ms
  duration: number; // replay of the incident itself, ms
  total: number; // with the tail
  fireAt: number[]; // replay ms at which each event fires
}

const ms = (iso: string) => Date.parse(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);

export function timeline(detail: IncidentDetail): Timeline {
  const start = ms(detail.cluster_start);
  const span = Math.max(0, ms(detail.cluster_end) - start);
  const duration = replayDuration(detail.events.length);
  const fireAt = detail.events.map((e) => (span > 0 ? (duration * (ms(e.time) - start)) / span : 0));
  return { start, span, duration, total: duration + TAIL_MS, fireAt };
}

/** Events that have happened by `elapsed` (they are in time order). */
export function firedCount(t: Timeline, elapsed: number): number {
  let n = 0;
  while (n < t.fireAt.length && t.fireAt[n] <= elapsed) n++;
  return n;
}

/** The incident's own clock at `elapsed`, as an ISO timestamp. */
export function clockAt(t: Timeline, elapsed: number): string {
  const share = t.duration > 0 ? Math.min(1, Math.max(0, elapsed / t.duration)) : 1;
  return new Date(t.start + share * t.span).toISOString();
}

type Point = [number, number];

/** A gentle curve from a to b (a quadratic Bézier bowed to one side), `steps` segments long. */
export function arcPoints(a: Point, b: Point, steps = 24): Point[] {
  const [dx, dy] = [b[0] - a[0], b[1] - a[1]];
  const control: Point = [(a[0] + b[0]) / 2 - dy * 0.2, (a[1] + b[1]) / 2 + dx * 0.2];
  const points: Point[] = [];
  for (let i = 0; i <= steps; i++) {
    const s = i / steps;
    const u = 1 - s;
    points.push([
      u * u * a[0] + 2 * u * s * control[0] + s * s * b[0],
      u * u * a[1] + 2 * u * s * control[1] + s * s * b[1],
    ]);
  }
  return points;
}

/** How late a train was where its arc lands: the public timetable when known. */
export const landedDelay = (e: IncidentEvent): number => e.went_to.public_delay_min ?? e.went_to.delay_min;

/** Each train once: its latest event that has fired (its state after this incident so far). */
export function trainsSoFar(detail: IncidentDetail, fired: number): IncidentEvent[] {
  const byTrain = new Map<string, IncidentEvent>();
  for (const e of detail.events.slice(0, fired)) byTrain.set(e.train_id, e);
  return [...byTrain.values()];
}

/** Later incidents the trains went on to, each place once, with the trains that reached it. */
export function laterIncidents(detail: IncidentDetail): { incident: LinkedIncident; trains: string[] }[] {
  const found = new Map<string, { incident: LinkedIncident; trains: string[] }>();
  for (const e of trainsSoFar(detail, detail.events.length)) {
    const next = e.went_on_to;
    if (!next) continue;
    const key = `${next.stanox}@${next.cluster_start}`;
    const entry = found.get(key) ?? { incident: next, trains: [] };
    entry.trains.push(e.headcode);
    found.set(key, entry);
  }
  return [...found.values()].sort((a, b) => ms(a.incident.time) - ms(b.incident.time));
}

type Feature<G> = { type: "Feature"; geometry: G; properties: Record<string, string | number | boolean> };
type Collection<G> = { type: "FeatureCollection"; features: Feature<G>[] };
type PointGeometry = { type: "Point"; coordinates: Point };
type LineGeometry = { type: "LineString"; coordinates: Point[] };

export interface RippleFrame {
  pulses: Collection<PointGeometry>;
  arcs: Collection<LineGeometry>;
  landings: Collection<PointGeometry>;
  core: Collection<PointGeometry>;
}

/** Everything the map draws at `elapsed`. Arcs and landings only for places with coordinates. */
export function rippleFrame(detail: IncidentDetail, t: Timeline, elapsed: number): RippleFrame {
  const frame: RippleFrame = {
    pulses: { type: "FeatureCollection", features: [] },
    arcs: { type: "FeatureCollection", features: [] },
    landings: { type: "FeatureCollection", features: [] },
    core: { type: "FeatureCollection", features: [] },
  };
  if (!detail.on_map || detail.latitude === null || detail.longitude === null) return frame;
  const origin: Point = [detail.longitude, detail.latitude];
  const fired = firedCount(t, elapsed);

  let minutes = 0;
  detail.events.slice(0, fired).forEach((e, i) => {
    minutes += e.gain_min;
    const age = elapsed - t.fireAt[i];
    if (age < PULSE_MS) {
      const k = age / PULSE_MS;
      frame.pulses.features.push({
        type: "Feature",
        geometry: { type: "Point", coordinates: origin },
        properties: { radius: 6 + (14 + 2.2 * Math.min(e.gain_min, 40)) * k, opacity: 1 - k, primary: e.seq === 1 },
      });
    }
  });
  if (fired > 0) {
    frame.core.features.push({
      type: "Feature",
      geometry: { type: "Point", coordinates: origin },
      properties: { radius: 5 + 2.2 * Math.sqrt(minutes), minutes },
    });
  }

  const seqIndex = new Map(detail.events.map((e, i) => [e.seq, i]));
  for (const e of trainsSoFar(detail, fired)) {
    const w = e.went_to;
    if (!w.on_map || w.latitude === null || w.longitude === null || w.stanox === detail.stanox) continue;
    const age = elapsed - t.fireAt[seqIndex.get(e.seq)!];
    const share = Math.min(1, Math.max(0, age / ARC_MS));
    const points = arcPoints(origin, [w.longitude, w.latitude]);
    const shown = points.slice(0, Math.max(2, Math.ceil(share * (points.length - 1)) + 1));
    const late = landedDelay(e);
    frame.arcs.features.push({
      type: "Feature",
      geometry: { type: "LineString", coordinates: shown },
      properties: { headcode: e.headcode, late, primary: e.is_primary_train },
    });
    if (share >= 1) {
      frame.landings.features.push({
        type: "Feature",
        geometry: { type: "Point", coordinates: [w.longitude, w.latitude] },
        properties: { headcode: e.headcode, late, label: `${e.headcode} ${late > 0 ? "+" : ""}${late}` },
      });
    }
  }
  return frame;
}
