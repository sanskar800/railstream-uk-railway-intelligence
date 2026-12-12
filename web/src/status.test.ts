import { describe, expect, it } from "vitest";

import { age, change, checkValue, dayState, jobState, lastDays, since, took } from "./status";

describe("status helpers", () => {
  it("writes ages for people", () => {
    expect(age(null)).toBe("–");
    expect(age(2.2)).toBe("now");
    expect(age(52.8)).toBe("53 s");
    expect(age(789.8)).toBe("13 min");
    expect(age(7500)).toBe("2 h 5 min");
    expect(age(7200)).toBe("2 h");
    expect(age(3 * 86400 + 4 * 3600)).toBe("3 d 4 h");
    expect(took(0.4)).toBe("1 s");
    expect(took(56)).toBe("56 s");
    expect(took(533)).toBe("9 min");
    expect(took(null)).toBe("–");
  });

  it("measures time from the server's clock", () => {
    expect(since("2026-12-12T22:30:00+00:00", "2026-12-12T22:40:00+00:00")).toBe(600);
    expect(since(null, "2026-12-12T22:40:00+00:00")).toBeNull();
  });

  it("turns a day's runs into a state", () => {
    expect(dayState({ ok: 87, failed: 0 })).toBe("ok");
    expect(dayState({ ok: 71, failed: 21 })).toBe("late");
    expect(dayState({ ok: 0, failed: 92 })).toBe("down");
    expect(dayState(undefined)).toBe("unknown");
    expect(jobState("running")).toBe("ok");
    expect(jobState("failed")).toBe("down");
  });

  it("lists the last days, oldest first, in UTC", () => {
    expect(lastDays("2026-12-12T22:40:00+00:00", 3)).toEqual(["2026-12-10", "2026-12-11", "2026-12-12"]);
  });

  it("formats changes and check values", () => {
    expect(change(1484, 300)).toBe("1,484 → 300");
    expect(change(null, 3)).toBe("–");
    expect(checkValue(6)).toBe("6");
    expect(checkValue(0.653346727507187)).toBe("0.65");
  });
});
