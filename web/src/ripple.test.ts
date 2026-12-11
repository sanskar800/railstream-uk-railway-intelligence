import { describe, expect, it } from "vitest";

import type { IncidentDetail, IncidentEvent } from "./api";
import { ARC_MS, arcPoints, clockAt, firedCount, laterIncidents, replayDuration, rippleFrame, timeline, trainsSoFar } from "./ripple";

const place = { crs: null, latitude: 52.0, longitude: -1.0, on_map: true };

function event(seq: number, train: string, time: string, gain: number, wentTo: Partial<IncidentEvent["went_to"]> = {}): IncidentEvent {
  return {
    seq, train_id: `77${train}MP18`, headcode: train, toc_id: "88", operator: "GTR", is_passenger: true,
    is_primary_train: train === "1M98", time, gain_min: gain, delay_min: gain, later_gain_min: 0, later_recovered_min: 0,
    went_to: { stanox: "72410", name: "EUSTON LONDON", time, delay_min: 12, public_delay_min: null, ...place, latitude: 51.5, longitude: -0.13, ...wentTo },
    came_from: null, went_on_to: null,
  };
}

// 1M98 opens the incident at 16:57; 2B34 at 17:27 (half way); 1M98 again at 17:57 (the end).
const detail: IncidentDetail = {
  stanox: "65630", name: "BIRMINGHAM NEW STREET", day: "2026-11-18", ...place,
  cluster_start: "2026-11-18T16:57:00+00:00", cluster_end: "2026-11-18T17:57:00+00:00",
  primary_headcode: "1M98", primary_delay_min: 7, reactionary_trains: 1, reactionary_delay_min: 10,
  passenger_reactionary_delay_min: 10, delay_events: 3,
  spread: { trains: 2, places_reached: 2, late_at_last_report: 2, minutes_late_at_last_report: 18, trains_in_later_incidents: 1 },
  events: [
    event(1, "1M98", "2026-11-18T16:57:00+00:00", 7),
    event(2, "2B34", "2026-11-18T17:27:00+00:00", 10, { stanox: "65630", public_delay_min: 6 }),
    event(3, "1M98", "2026-11-18T17:57:00+00:00", 4),
  ],
};

describe("ripple replay", () => {
  const t = timeline(detail);

  it("fires events in proportion to real time", () => {
    expect(t.duration).toBe(replayDuration(3));
    expect(t.fireAt).toEqual([0, t.duration / 2, t.duration]);
    expect(firedCount(t, 0)).toBe(1);
    expect(firedCount(t, t.duration / 2 - 1)).toBe(1);
    expect(firedCount(t, t.total)).toBe(3);
    expect(clockAt(t, t.duration / 2)).toBe("2026-11-18T17:27:00.000Z");
  });

  it("keeps one entry per train: its latest event so far", () => {
    expect(trainsSoFar(detail, 3).map((e) => e.seq)).toEqual([3, 2]);
  });

  it("grows each arc after its train is hit, then lands it", () => {
    const early = rippleFrame(detail, t, ARC_MS / 2);
    expect(early.arcs.features).toHaveLength(1); // 2B34 stayed at Birmingham: no arc
    expect(early.arcs.features[0].geometry.coordinates.length).toBeLessThan(25);
    expect(early.landings.features).toHaveLength(0);
    const later = rippleFrame(detail, t, ARC_MS + 1);
    expect(later.landings.features[0].properties.label).toBe("1M98 +12");
    expect(later.pulses.features[0].properties.primary).toBe(true);
    expect(later.core.features[0].properties.minutes).toBe(7);
  });

  it("draws nothing where the incident has no coordinates", () => {
    const frame = rippleFrame({ ...detail, on_map: false, latitude: null, longitude: null }, t, t.total);
    expect(frame.arcs.features).toHaveLength(0);
  });

  it("curves from one end to the other", () => {
    const points = arcPoints([0, 0], [10, 0], 4);
    expect(points[0]).toEqual([0, 0]);
    expect(points[4]).toEqual([10, 0]);
    expect(points[2][1]).not.toBe(0); // bowed
  });

  it("lists later incidents once each, with the trains that reached them", () => {
    const next = { stanox: "99999", name: "SOME JUNCTION", crs: null, cluster_start: "2026-11-18T18:10:00+00:00", time: "2026-11-18T18:10:00+00:00", gain_min: 3, latitude: null, longitude: null, on_map: false };
    const withLinks = { ...detail, events: detail.events.map((e) => (e.seq === 3 ? { ...e, went_on_to: next } : e)) };
    expect(laterIncidents(withLinks)).toEqual([{ incident: next, trains: ["1M98"] }]);
  });
});
