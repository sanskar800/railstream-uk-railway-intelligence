import { describe, expect, it } from "vitest";

import { bytes, cellText, completionSchema, EXAMPLES, isNumeric, londonTime, seconds, starterSql } from "./explorer";

describe("explorer helpers", () => {
  it("builds the completion schema as lake.namespace.table -> columns", () => {
    const schema = completionSchema([
      { namespace: "gold", tables: [{ name: "locations", columns: ["stanox", "crs"] }] },
      { namespace: "ops", tables: [] },
    ]);
    expect(schema).toEqual({ lake: { gold: { locations: ["stanox", "crs"] }, ops: {} } });
  });

  it("shows NULL, JSON for nested values, and big ids as given", () => {
    expect(cellText(null)).toBe("NULL");
    expect(cellText([1, { a: "b" }])).toBe('[1,{"a":"b"}]');
    expect(cellText("9007199254740993")).toBe("9007199254740993");
    expect(cellText(false)).toBe("false");
  });

  it("right-aligns DuckDB's numeric types only", () => {
    expect(isNumeric("BIGINT")).toBe(true);
    expect(isNumeric("DECIMAL(18,3)")).toBe(true);
    expect(isNumeric("double")).toBe(true);
    expect(isNumeric("VARCHAR")).toBe(false);
    expect(isNumeric("TIMESTAMP WITH TIME ZONE")).toBe(false);
    expect(isNumeric("INTEGER[]")).toBe(true); // a list: still starts with the type; harmless
  });

  it("formats sizes and durations", () => {
    expect(bytes(null)).toBe("–");
    expect(bytes(512)).toBe("512 B");
    expect(bytes(11_200_000)).toBe("11.2 MB");
    expect(bytes(1_460_000_000)).toBe("1.5 GB");
    expect(bytes(250_000)).toBe("250 KB");
    expect(seconds(840)).toBe("840 ms");
    expect(seconds(1234)).toBe("1.2 s");
  });

  it("shows snapshot times in UK time", () => {
    expect(londonTime("2026-07-01T12:00:05+00:00")).toContain("13:00:05"); // BST
    expect(londonTime("2026-12-01T12:00:05+00:00")).toContain("12:00:05");
  });

  it("offers read-only examples against the lake", () => {
    expect(starterSql("lake.gold.locations")).toBe("SELECT *\nFROM lake.gold.locations\nLIMIT 100");
    for (const example of EXAMPLES) {
      expect(example.sql).toMatch(/^SELECT /);
      expect(example.sql).toContain("FROM lake.");
      expect(example.sql).not.toContain(";");
    }
  });
});
