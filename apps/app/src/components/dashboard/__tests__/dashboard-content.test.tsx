import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import DashboardContent from "@/components/dashboard/dashboard-content";
import { apiFailureMessage } from "@/lib/api-error-status";

const answer = vi.hoisted(() => vi.fn());
vi.mock("@/hooks/api/use-dashboard", () => ({
  statsQueryOptions: () => ({
    queryKey: ["stats"],
    queryFn: () => ({ queued: 3, running: 0, scheduled: 0 }),
  }),
  analyticsQueryOptions: () => ({
    queryKey: ["analytics"],
    queryFn: answer,
    retry: false,
  }),
}));
vi.mock("@/components/dashboard/live-activity-feed", () => ({
  default: () => null,
}));
vi.mock("@/components/dashboard/recent-runs-table", () => ({
  default: () => <p>recent runs</p>,
}));
vi.mock("@/components/dashboard/project-cost-card", () => ({
  default: () => <p>project costs</p>,
}));
vi.mock("@/components/dashboard/failed-runs-by-job-chart", () => ({
  default: () => <p>chart</p>,
}));
vi.mock("@/components/dashboard/queue-health-chart", () => ({
  default: () => <p>chart</p>,
}));
vi.mock("@/components/dashboard/run-duration-trends-chart", () => ({
  default: () => <p>chart</p>,
}));
vi.mock("@/components/dashboard/runs-chart", () => ({
  default: () => <p>chart</p>,
}));
vi.mock("@/components/dashboard/status-distribution-chart", () => ({
  default: () => <p>chart</p>,
}));
vi.mock("@/components/dashboard/throughput-chart", () => ({
  default: () => <p>chart</p>,
}));
vi.mock("@/components/dashboard/top-jobs-chart", () => ({
  default: () => <p>chart</p>,
}));

const show = (canReadUsage = true) =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      <DashboardContent
        activeProjectId="project"
        canReadUsage={canReadUsage}
        hasProject
      />
    </QueryClientProvider>
  );

const failure = (status: number, code: string) =>
  new Error(
    apiFailureMessage(
      "GET",
      "/v2/analytics/performance",
      status,
      JSON.stringify({ code, message: "why" })
    )
  );

describe("DashboardContent", () => {
  afterEach(() => {
    cleanup();
    answer.mockReset();
  });

  it("INS-024 without ClickHouse says so once and shows no zero for a number it does not have", async () => {
    answer.mockRejectedValue(failure(503, "analytics_not_configured"));
    show();
    expect(await screen.findByText("Analytics need ClickHouse")).toBeTruthy();
    expect(screen.getAllByText("n/a")).toHaveLength(3);
    expect(screen.queryByText("0.0%")).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(screen.getAllByText("chart"), "only the queue").toHaveLength(1);
    expect(screen.getByText("recent runs")).toBeTruthy();
    expect(await screen.findByText("3")).toBeTruthy();
  });

  it("INS-092 offers another try while ClickHouse is down", async () => {
    answer.mockRejectedValue(failure(503, "analytics_unavailable"));
    show();
    expect(await screen.findByText("Analytics are unavailable")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Retry" })).toBeTruthy();
  });

  it.each([
    true,
    false,
  ])("shows the costs when the person reads the usage of the organization: %s", (canReadUsage) => {
    answer.mockRejectedValue(failure(503, "analytics_unavailable"));
    show(canReadUsage);
    expect(screen.queryByText("project costs") !== null).toBe(canReadUsage);
  });

  it("shows the numbers of an answer", async () => {
    answer.mockResolvedValue({
      throughput: { completed: 9, failed: 1, timed_out: 0, canceled: 0 },
      health_summary: { success_rate: 0.9, active_jobs: 1, total_jobs: 1 },
      slowest_jobs: [],
    });
    show();
    expect(await screen.findByText("90.0%")).toBeTruthy();
    expect(screen.queryByText("n/a")).toBeNull();
    expect(screen.getAllByText("chart")).toHaveLength(7);
  });
});
