import { describe, expect, it } from "vitest";

import { clock, dayLabel, delayColour, duration, hourRange, localDay, num, pctText, placeName } from "./format";

describe("format", () => {
  it("formats numbers and missing values", () => {
    expect(num(125998)).toBe("125,998");
    expect(num(null)).toBe("–");
    expect(pctText(89.94)).toBe("89.9%");
  });

  it("labels days and hours", () => {
    expect(dayLabel("2026-11-18")).toBe("Wed 18 Nov 2026");
    expect(dayLabel("2026-09-01")).toBe("Tue 1 Sep 2026");
    expect(hourRange(23)).toBe("23:00–00:00");
  });

  it("shows UK local time from UTC timestamps", () => {
    expect(clock("2026-11-18T16:57:00")).toBe("16:57"); // GMT in November
    expect(clock("2026-07-18T16:57:00+00:00")).toBe("17:57"); // BST in July
  });

  it("writes TRUST place names as people do", () => {
    expect(placeName("BIRMINGHAM NEW STREET")).toBe("Birmingham New Street");
    expect(placeName("STOKE-ON-TRENT")).toBe("Stoke-on-Trent");
    expect(placeName("KING'S CROSS LONDON")).toBe("King's Cross London");
    expect(placeName("COLTON JN")).toBe("Colton Junction");
  });

  it("uses the colour-blind-safe delay scale", () => {
    expect(delayColour(2)).toBe("#1d4ed8");
    expect(delayColour(18)).toBe("#b45309");
    expect(delayColour(29)).toBe("#c2410c");
  });

  it("finds an incident's UK day and length", () => {
    expect(localDay("2026-07-18T23:30:00+00:00")).toBe("2026-07-19"); // BST: already the 19th
    expect(localDay("2026-11-18T23:30:00Z")).toBe("2026-11-18");
    expect(duration("2026-11-18T16:57:00Z", "2026-11-18T18:53:00Z")).toBe("1 h 56 min");
    expect(duration("2026-11-18T16:57:00Z", "2026-11-18T17:32:00Z")).toBe("35 min");
  });
});
