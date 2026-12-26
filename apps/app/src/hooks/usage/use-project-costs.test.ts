import { describe, expect, it } from "vitest";
import { withProjectNames } from "@/hooks/usage/use-project-costs";
import { publicId } from "@/lib/public-id";

const PAYMENTS = "01a29faa-2624-7696-823b-0f9cc631023e";
const GONE = "01a29fa9-1624-774d-848b-9fa1b2981a35";

describe("withProjectNames", () => {
  it.each([
    ["the UUID", PAYMENTS],
    ["the public id", publicId("prj", PAYMENTS)],
  ])("names a project that the dashboard stored by %s", (_, id) => {
    const costs = [{ project_id: PAYMENTS, name: PAYMENTS, runs: 3 }];

    expect(withProjectNames(costs, [{ id, name: "Payments" }])).toEqual([
      { project_id: PAYMENTS, name: "Payments", runs: 3 },
    ]);
  });

  it("keeps the id of a project that is gone", () => {
    const costs = [{ project_id: GONE, name: GONE }];

    expect(withProjectNames(costs, [])).toEqual(costs);
  });
});
