import { describe, expect, it } from "vitest";
import { deploymentMove } from "../deployment-move";

const deployment = (
  day: number,
  status: string,
  environment = "production"
) => ({
  created_at: `2026-01-0${day}T00:00:00Z`,
  environment,
  status,
});
const active = deployment(2, "promoted");

describe("deploymentMove", () => {
  it.each([
    ["older than the active one", deployment(1, "finalized"), "rollback"],
    ["newer than the active one", deployment(3, "finalized"), "promote"],
    [
      "older than the active one of another environment",
      deployment(1, "finalized", "staging"),
      "promote",
    ],
    ["the active one", active, undefined],
    ["a draft", deployment(3, "draft"), undefined],
  ])("for %s", (_, target, move) => {
    expect(deploymentMove(target, [active, target])).toBe(move);
  });
});
