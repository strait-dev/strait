import { describe, expect, it } from "vitest";
import type { RunStatus } from "@/hooks/api/types";
import { numbersOfRuns } from "../health-numbers";
import {
  changedRunIds,
  durationScale,
  formatRate,
  groupRuns,
  type HistoryRun,
  runMillis,
  runNumbers,
} from "../history";
import { holdRows } from "../use-live-rows";

const START = Date.parse("2026-01-01T00:00:00Z");
const at = (millis: number) => new Date(START + millis).toISOString();

const run = (
  id: string,
  status: RunStatus,
  millis: number | null = 100
): HistoryRun => ({
  id,
  status,
  created_at: at(0),
  started_at: millis === null ? undefined : at(0),
  finished_at: millis === null ? undefined : at(millis),
});

describe("how long a run took", () => {
  it("is the time from its start to its end", () => {
    expect(runMillis(run("a", "completed", 1500), 0)).toBe(1500);
  });

  it("grows while the run runs", () => {
    const running = { ...run("a", "running"), finished_at: undefined };
    expect(runMillis(running, START + 3000)).toBe(3000);
  });

  it("is not known before the start, nor for an ended run without an end", () => {
    expect(runMillis(run("a", "queued", null), START)).toBeNull();
    const lost = { ...run("a", "failed"), finished_at: undefined };
    expect(runMillis(lost, START + 3000)).toBeNull();
  });

  it("is never negative when the clocks differ", () => {
    const running = { ...run("a", "running"), finished_at: undefined };
    expect(runMillis(running, START - 500)).toBe(0);
  });
});

describe("the runs of each row", () => {
  it("are grouped by owner in the order they came", () => {
    const groups = groupRuns([
      { ...run("3", "completed"), owner: "a" },
      { ...run("2", "failed"), owner: "b" },
      { ...run("1", "completed"), owner: "a" },
    ]);
    expect(groups.get("a")?.map(({ id }) => id)).toEqual(["3", "1"]);
    expect(groups.get("b")?.map(({ id }) => id)).toEqual(["2"]);
    expect(groups.has("c")).toBe(false);
  });
});

describe("the numbers of the runs", () => {
  it("leave out what was canceled and what has not ended", () => {
    const numbers = runNumbers([
      run("5", "running", null),
      run("4", "canceled"),
      run("3", "completed", 300),
      run("2", "timed_out", 200),
      run("1", "completed", 100),
    ]);
    expect(numbers.succeeded).toBe(2);
    expect(numbers.failed).toBe(1);
    expect(numbers.successRate).toBeCloseTo(66.67, 1);
    expect(numbers.medianMs).toBe(200);
    expect(numbers.longestMs).toBe(300);
    expect(numbers.lastFailure?.id).toBe("2");
    expect(numbers.failuresInARow).toBe(0);
  });

  it("count the failures since the last success", () => {
    const numbers = runNumbers([
      run("4", "failed"),
      run("3", "canceled"),
      run("2", "dead_letter"),
      run("1", "completed"),
    ]);
    expect(numbers.failuresInARow).toBe(2);
    expect(numbers.lastFailure?.id).toBe("4");
  });

  it("have no rate when no run was judged", () => {
    const numbers = runNumbers([run("1", "queued", null)]);
    expect(numbers.successRate).toBeNull();
    expect(numbers.failuresInARow).toBe(0);
    expect(numbers.medianMs).toBeNull();
  });

  it("say when they are only of the newest runs", () => {
    const [total] = numbersOfRuns([run("1", "completed")], true).others;
    expect(total).toEqual({
      label: "Total runs",
      value: "1+",
      note: "The numbers are of the last 1",
    });
  });
});

describe("a rate", () => {
  it("is 100% or 0% only when that is exact", () => {
    expect(formatRate(100)).toBe("100%");
    expect(formatRate(99.9)).toBe("99%");
    expect(formatRate(0.2)).toBe("1%");
    expect(formatRate(0)).toBe("0%");
    expect(formatRate(66.67)).toBe("67%");
  });
});

describe("the scale of the bars", () => {
  it("ends at the longest run", () => {
    expect(durationScale([100, 200, 150, 120, 180, 0])).toBe(200);
  });

  it("ends lower when one run is far longer than the rest", () => {
    expect(durationScale([100, 100, 100, 100, 100, 9000])).toBe(150);
  });

  it("is zero when nothing has a duration", () => {
    expect(durationScale([0, 0])).toBe(0);
  });
});

describe("the rows that are news", () => {
  it("are the new runs and the ones with another status", () => {
    const before = new Map<string, RunStatus>([
      ["1", "completed"],
      ["2", "running"],
    ]);
    const newer = { ...run("3", "queued", null), created_at: at(10) };
    const older = { ...run("0", "completed"), created_at: at(-10) };
    expect(
      changedRunIds(before, START, [
        newer,
        run("2", "completed"),
        run("1", "completed"),
        older,
      ])
    ).toEqual(["3", "2"]);
  });
});

describe("rows that are held in place", () => {
  it("keep their order, take their latest state, and count the new ones", () => {
    const held = [run("2", "running"), run("1", "completed")];
    const latest = [run("3", "queued", null), run("2", "completed")];
    const { rows, waiting } = holdRows(held, latest);
    expect(rows.map(({ id, status }) => [id, status])).toEqual([
      ["2", "completed"],
      ["1", "completed"],
    ]);
    expect(waiting).toBe(1);
  });
});
