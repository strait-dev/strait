import { describe, expect, it } from "vitest";
import {
  changeSince,
  durationColumns,
  fillBuckets,
  formatBucket,
  formatBucketTick,
  formatKnownMillis,
  formatRate,
  periodRanges,
  rateAxisStart,
  runBucket,
  runTotals,
  successRate,
} from "@/lib/charts";

const NOW = Date.parse("2026-03-10T14:25:00Z");

describe("periodRanges", () => {
  it("starts 24 hours on a whole hour, and compares with the same hours a day before", () => {
    expect(periodRanges("24h", NOW)).toEqual({
      current: {
        from: "2026-03-09T15:00:00.000Z",
        to: "2026-03-10T14:25:00.000Z",
      },
      previous: {
        from: "2026-03-08T15:00:00.000Z",
        to: "2026-03-09T14:25:00.000Z",
      },
    });
  });

  it("stays within the 90 days that the API allows", () => {
    const { current } = periodRanges("90d", NOW);
    expect(current.from).toBe("2025-12-11T00:00:00.000Z");
    const days = (Date.parse(current.to) - Date.parse(current.from)) / 864e5;
    expect(days).toBeLessThanOrEqual(90);
  });
});

describe("fillBuckets", () => {
  it("gives a row to each hour, also to one that the API left out", () => {
    const { current } = periodRanges("24h", NOW);
    const rows = fillBuckets(
      [{ period: "2026-03-10T02:00:00Z", total: 4 }],
      current,
      "hour",
      { total: 0 }
    );
    expect(rows).toHaveLength(24);
    expect(rows.filter(({ total }) => total > 0)).toEqual([
      { period: "2026-03-10T02:00:00.000Z", total: 4 },
    ]);
    expect(rows.at(-1)?.period).toBe("2026-03-10T14:00:00.000Z");
  });
});

describe("run counts", () => {
  const bucket = runBucket({
    period: "p",
    completed: 6,
    failed: 2,
    timed_out: 1,
    total: 10,
  });

  it("puts every run in one group, a timeout with the failures", () => {
    expect(bucket).toEqual({
      period: "p",
      completed: 6,
      failed: 3,
      timed_out: 1,
      stopped: 1,
      total: 10,
    });
  });

  it("adds up the buckets", () => {
    expect(runTotals([bucket, bucket])).toEqual({
      completed: 12,
      failed: 6,
      timed_out: 2,
      stopped: 2,
      total: 20,
    });
  });

  it("knows no success rate without a run", () => {
    expect(successRate({ completed: 0, total: 0 })).toBeNull();
    expect(successRate({ completed: 0, total: 2 })).toBe(0);
  });
});

it.each([
  [100, "100%"],
  [99.99, "99.9%"],
  [90, "90.0%"],
  [0, "0.0%"],
])("formats a rate of %s as %s", (rate, text) => {
  expect(formatRate(rate)).toBe(text);
});

it.each([
  [120, 100, "percent", { direction: "up", text: "+20%" }],
  [95.5, 97, "points", { direction: "down", text: "-1.5 pts" }],
  [3, 0, "count", { direction: "up", text: "+3" }],
  [100.2, 100, "percent", { direction: "neutral", text: "No change" }],
  [5, 0, "percent", null],
  [null, 5, "points", null],
  [5, null, "points", null],
] as const)("compares %s with %s in %s", (current, previous, unit, change) => {
  expect(changeSince(current, previous, unit)).toEqual(change);
});

it("starts the axis of a rate a step under the lowest one", () => {
  expect(rateAxisStart([97, 95, null])).toBe(90);
  expect(rateAxisStart([90])).toBe(80);
  expect(rateAxisStart([0, 100])).toBe(0);
  expect(rateAxisStart([null])).toBe(0);
});

it("names a day in UTC, as the API counts it", () => {
  expect(formatBucketTick("2026-03-10T00:00:00Z", "day")).toBe("Mar 10");
  expect(formatBucket("2026-03-10T00:00:00Z", "day")).toBe("Tue, Mar 10");
});

it("has no value for a duration that is not known", () => {
  expect(formatKnownMillis(null)).toBe("n/a");
});

it("keeps the order of the duration groups and shows an empty one", () => {
  const columns = durationColumns([
    { range: ">60s", count: 2 },
    { range: "<1s", count: 7 },
  ]);
  expect(columns.map(({ count }) => count)).toEqual([7, 0, 0, 0, 2]);
  expect(columns[0].label).toBe("< 1s");
});
