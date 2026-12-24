import { describe, expect, it } from "vitest";
import { analyticsTarget } from "@/components/charts/analytics-target";
import { changeVariant } from "@/components/charts/headline";
import { sparklinePath } from "@/components/charts/sparkline";
import { publicId } from "@/lib/public-id";

const UUID = "0190a1b2-c3d4-7e5f-8a6b-1c2d3e4f5a6b";
const JOB_ID = publicId("job", UUID);
const WORKFLOW_ID = publicId("wf", UUID);

describe("sparklinePath", () => {
  it("breaks the line where a value is not known", () => {
    const path = sparklinePath([1, 2, null, 3, 4]);
    expect(path.match(/M/g)).toHaveLength(2);
  });

  it("draws a flat line in the middle, and nothing for a single value", () => {
    expect(sparklinePath([5, 5])).toBe("M0.0,12.0L100.0,12.0");
    expect(sparklinePath([null, 5])).toBe("");
  });
});

describe("analyticsTarget", () => {
  const targets = {
    job: [{ id: JOB_ID, name: "Send email" }],
    workflow: [{ id: WORKFLOW_ID, name: "Onboarding" }],
  };

  it("names a job", () => {
    expect(
      analyticsTarget({ job_id: JOB_ID, slug: "send-email" }, targets)
    ).toMatchObject({ kind: "job", name: "Send email" });
  });

  it("finds the workflow behind what the API calls a job", () => {
    expect(
      analyticsTarget({ job_id: JOB_ID, slug: "" }, { ...targets, job: [] })
    ).toEqual({ id: WORKFLOW_ID, kind: "workflow", name: "Onboarding" });
  });

  it("gives no link to what it cannot place", () => {
    expect(
      analyticsTarget({ job_id: JOB_ID, slug: "" }, { job: [], workflow: [] })
        .kind
    ).toBeUndefined();
  });
});

it.each([
  ["up", "up", "success"],
  ["up", "down", "destructive"],
  ["down", "down", "success"],
  ["up", "either", "secondary"],
  ["neutral", "down", "secondary"],
] as const)("a move %s of a number that is best %s reads as %s", (direction, good, variant) => {
  expect(changeVariant({ direction, text: "" }, good)).toBe(variant);
});
