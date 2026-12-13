import { describe, expect, it } from "vitest";
import { queryKeys } from "../query-keys";

describe("projectBudgetQueryOptions", () => {
  it("returns correct query key with project ID", () => {
    const key = queryKeys.usage.projectBudget("proj-123").queryKey;
    expect(key).toEqual(["usage", "projectBudget", "proj-123"]);
  });
});
