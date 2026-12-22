import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  type UsageLimit,
  usageLimitsQueryOptions,
} from "@/hooks/usage/use-usage-limits";
import { ProjectLimits } from "../project-limits";

vi.mock("@/hooks/usage/use-usage-limits", () => ({
  usageLimitsQueryOptions: () => ({
    queryKey: ["limits"],
    queryFn: () => [],
    staleTime: Number.POSITIVE_INFINITY,
  }),
}));

const limit = (fields: Partial<UsageLimit>): UsageLimit => ({
  key: "runs_per_day",
  meter: "runs",
  period: "day",
  limit: 1000,
  used: 250,
  remaining: 750,
  reset_at: "2026-01-02T00:00:00Z",
  ...fields,
});

function show(limits: UsageLimit[]) {
  const client = new QueryClient();
  client.setQueryData(usageLimitsQueryOptions().queryKey, limits);
  render(
    <QueryClientProvider client={client}>
      <ProjectLimits />
    </QueryClientProvider>
  );
}

describe("ProjectLimits", () => {
  afterEach(cleanup);

  it("shows what is used of a limit and what is left", () => {
    show([limit({})]);

    expect(screen.getByText("Runs per day")).toBeTruthy();
    expect(screen.getByText("250 of 1,000")).toBeTruthy();
    expect(screen.getByText("750 remaining")).toBeTruthy();
    expect(screen.queryByText("Limit reached")).toBeNull();
  });

  it("says when a limit is reached, and shows a cost in dollars", () => {
    show([
      limit({
        key: "compute_cost_per_month",
        meter: "compute_cost",
        limit: 5_000_000,
        used: 6_000_000,
        remaining: -1_000_000,
      }),
    ]);

    expect(screen.getByText("Limit reached")).toBeTruthy();
    expect(screen.getByText("$6.00 of $5.00")).toBeTruthy();
    expect(screen.getByText("$0.00 remaining")).toBeTruthy();
  });

  it("says when there are no limits", () => {
    show([]);

    expect(screen.getByText("This project has no usage limits.")).toBeTruthy();
  });
});
