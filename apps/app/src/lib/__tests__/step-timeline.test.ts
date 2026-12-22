import { describe, expect, it } from "vitest";
import type { RunStep } from "@/hooks/api/types";
import { stepTimeline } from "../step-timeline";

const at = (seconds: number) =>
  new Date(Date.UTC(2026, 0, 1, 0, 0, seconds)).toISOString();
const step = (id: string, fields: Partial<RunStep> = {}): RunStep => ({
  id,
  run_id: "r1",
  step_ref: id,
  status: "completed",
  attempt: 1,
  ...fields,
});
const NOW = new Date(at(20)).getTime();

describe("stepTimeline", () => {
  it("places each step between the start and the end of its run, first started first", () => {
    const { rows, totalMs } = stepTimeline(
      [
        step("late", { started_at: at(5), finished_at: at(10) }),
        step("early", { started_at: at(0), finished_at: at(2) }),
      ],
      { started_at: at(0), finished_at: at(10) },
      NOW
    );

    expect(totalMs).toBe(10_000);
    expect(rows.map(({ step: { id }, bar }) => [id, bar])).toEqual([
      ["early", { left: 0, width: 20 }],
      ["late", { left: 50, width: 50 }],
    ]);
  });

  it("lets a step that goes on reach until now, and never past the end of the run", () => {
    const waiting = step("nap", { status: "waiting", started_at: at(10) });

    expect(
      stepTimeline([waiting], { started_at: at(0) }, NOW).rows[0].bar
    ).toEqual({ left: 50, width: 50 });
    expect(
      stepTimeline([waiting], { started_at: at(0), finished_at: at(15) }, NOW)
        .rows[0].bar
    ).toEqual({ left: (10 / 15) * 100, width: (5 / 15) * 100 });
  });

  it("does not read the clock: without now the axis ends at the last known time", () => {
    const { totalMs } = stepTimeline(
      [
        step("done", { started_at: at(0), finished_at: at(4) }),
        step("nap", { status: "waiting", started_at: at(6) }),
      ],
      { started_at: at(0) }
    );

    expect(totalMs).toBe(6000);
  });

  it("marks where a step started when its end is not known, and draws none for a step that has not started", () => {
    const { rows } = stepTimeline(
      [
        step("not yet", { status: "pending" }),
        step("all", { started_at: at(5) }),
      ],
      { started_at: at(0), finished_at: at(10) },
      NOW
    );

    expect(rows.map(({ step: { id }, bar }) => [id, bar])).toEqual([
      ["all", { left: 50, width: 0 }],
      ["not yet", null],
    ]);
  });

  it("has no length for a run with no times", () => {
    expect(stepTimeline([step("a")], {})).toEqual({
      rows: [{ step: step("a"), bar: null }],
      totalMs: 0,
    });
  });
});
