import { describe, expect, it } from "vitest";

import type { Journey, JourneyStop } from "./api";
import { alightingStops, biggestLoss, breakdownTo, defaultStop, repayBand } from "./journey";

function stop(seq: number, name: string, event: "ARRIVAL" | "DEPARTURE", delay: number, publicDelay: number | null = null): JourneyStop {
  return {
    seq, stanox: name, name, crs: null, event, planned: "", public: publicDelay === null ? null : "2026-11-18T10:03:00+00:00",
    actual: "", platform: null, delay_min: delay, public_delay_min: publicDelay, gained_min: 0, recovered_min: 0,
    latitude: null, longitude: null, on_map: false,
  };
}

// The golden 1Y07 shape: left 2 late, +18 Alnmouth, -3 Newcastle, +3 York, 21 at King's Cross.
const stops = [
  stop(1, "EDINBURGH", "DEPARTURE", 2, 2),
  stop(2, "ALNMOUTH", "ARRIVAL", 19),
  stop(3, "NEWCASTLE", "ARRIVAL", 16, 15),
  stop(4, "NEWCASTLE", "DEPARTURE", 16, 15),
  stop(5, "YORK", "ARRIVAL", 19, 18),
  stop(6, "KING'S CROSS LONDON", "ARRIVAL", 21, 26),
];
const loss = (seq: number, name: string, gain: number, lateStart = false) => ({
  seq, stanox: name, name, crs: null, time: "", gain_min: gain, delay_min: 0, late_start: lateStart, in_gold: true, incident: null,
});
const journey = {
  stops, origin: stops[0], last_report: stops[5],
  losses: [loss(2, "ALNMOUTH", 18), loss(5, "YORK", 3)],
  recoveries: [{ seq: 3, name: "NEWCASTLE", crs: null, time: "", recovered_min: 3 }],
} as unknown as Journey;

describe("journey story facts", () => {
  it("offers each public arrival once, the destination by default", () => {
    expect(alightingStops(journey).map((s) => s.name)).toEqual(["NEWCASTLE", "YORK", "KING'S CROSS LONDON"]);
    expect(defaultStop(journey)?.name).toBe("KING'S CROSS LONDON");
  });

  it("adds the lateness up to the chosen station", () => {
    const all = breakdownTo(journey, stops[5]);
    expect([all.startDelay, all.lost, all.recovered, all.smallSteps, all.finalDelay]).toEqual([2, 21, 3, 1, 21]);
    const newcastle = breakdownTo(journey, stops[2]);
    expect([newcastle.lost, newcastle.recovered, newcastle.smallSteps, newcastle.finalDelay]).toEqual([18, 3, -1, 16]);
    expect(biggestLoss(all)?.name).toBe("ALNMOUTH");
  });

  it("counts a late start as a loss of its own", () => {
    const late = { ...journey, losses: [loss(1, "EDINBURGH", 5, true), ...journey.losses] } as Journey;
    const b = breakdownTo(late, stops[5]);
    expect(b.lateStart?.gain_min).toBe(5);
    expect(b.lost).toBe(21); // the late start is in startDelay, not counted twice
  });

  it("names the Delay Repay band from public lateness", () => {
    expect(repayBand(14)).toBeNull();
    expect(repayBand(26)?.label).toBe("15–29 min");
    expect(repayBand(30)?.from).toBe(30);
    expect(repayBand(150)?.label).toBe("120 min or more");
    expect(repayBand(null)).toBeNull();
  });
});
