// "Why was my train late?": the facts of one journey up to the station where the passenger got
// off. Pure functions, so the page and the tests agree.

import type { Journey, JourneyLoss, JourneyStop } from "./api";

/** Stations a passenger can get off at: arrivals with a public (timetabled) time, each once. */
export function alightingStops(j: Journey): JourneyStop[] {
  const seen = new Set<string>();
  return j.stops.filter((s) => {
    if (s.event !== "ARRIVAL" || s.public === null || s.public_delay_min === null || seen.has(s.stanox)) return false;
    seen.add(s.stanox);
    return true;
  });
}

/** The default "your station": the last public arrival (the destination once it has arrived). */
export function defaultStop(j: Journey): JourneyStop | undefined {
  const stops = alightingStops(j);
  return stops[stops.length - 1];
}

/**
 * Delay Repay is claimed on lateness against the public timetable at the passenger's station.
 * Bands only: what each pays depends on the operator's scheme (some start at 15 min, others
 * at 30), so the page names the band and points to the operator.
 */
export function repayBand(publicDelay: number | null): { label: string; from: number } | null {
  if (publicDelay === null || publicDelay < 15) return null;
  if (publicDelay < 30) return { label: "15–29 min", from: 15 };
  if (publicDelay < 60) return { label: "30–59 min", from: 30 };
  if (publicDelay < 120) return { label: "60–119 min", from: 60 };
  return { label: "120 min or more", from: 120 };
}

export interface Breakdown {
  startDelay: number;
  lateStart: JourneyLoss | undefined;
  losses: JourneyLoss[]; // 3+ minute losses after the start, up to the stop
  lost: number;
  recovered: number;
  recoveries: Journey["recoveries"];
  smallSteps: number; // net change in steps under 3 minutes
  finalDelay: number; // working timetable, at the stop
}

/** How the lateness at `stop` adds up (working timetable): start + losses − recoveries + small steps. */
export function breakdownTo(j: Journey, stop: JourneyStop): Breakdown {
  const lateStart = j.losses.find((l) => l.late_start);
  const losses = j.losses.filter((l) => !l.late_start && l.seq <= stop.seq);
  const recoveries = j.recoveries.filter((r) => r.seq <= stop.seq);
  const startDelay = j.origin.delay_min;
  const lost = losses.reduce((n, l) => n + l.gain_min, 0);
  const recovered = recoveries.reduce((n, r) => n + r.recovered_min, 0);
  return {
    startDelay,
    lateStart,
    losses,
    lost,
    recovered,
    recoveries,
    smallSteps: stop.delay_min - startDelay - lost + recovered,
    finalDelay: stop.delay_min,
  };
}

/** The loss that cost the most minutes up to the stop (the late start counts too). */
export function biggestLoss(b: Breakdown): JourneyLoss | undefined {
  return [...(b.lateStart ? [b.lateStart] : []), ...b.losses].sort((x, y) => y.gain_min - x.gain_min)[0];
}
