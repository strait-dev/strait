import { describe, expect, it } from "vitest";
import { queryKeys } from "../query-keys";

describe("anomalyConfigQueryOptions", () => {
  it("returns correct query key", () => {
    const key = queryKeys.usage.anomalyConfig.queryKey;
    expect(key).toEqual(["usage", "anomalyConfig"]);
  });
});
