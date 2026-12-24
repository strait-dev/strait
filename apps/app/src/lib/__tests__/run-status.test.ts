import { describe, expect, it } from "vitest";
import { shownStatus } from "../run-status";

describe("shownStatus", () => {
  it.each([
    [
      "a job that failed and waits for its next attempt",
      2,
      undefined,
      "retrying",
    ],
    ["a job that has not started", 1, undefined, "queued"],
    ["a job without an attempt", undefined, undefined, "queued"],
  ])("says how %s is", (_name, attempt, started_at, shown) => {
    expect(shownStatus({ attempt, started_at, status: "queued" })).toBe(shown);
  });

  it("leaves every other status as the API says it", () => {
    expect(shownStatus({ attempt: 3, status: "running" })).toBe("running");
  });
});
