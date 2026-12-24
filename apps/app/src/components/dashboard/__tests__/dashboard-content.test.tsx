import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import DashboardContent from "@/components/dashboard/dashboard-content";
import type { RunsOverview } from "@/hooks/api/use-analytics";
import { apiFailureMessage } from "@/lib/api-error-status";
import { runBucket } from "@/lib/charts";
import type { AuthUser } from "@/routes/__root";

const NO_RUNS = /No run finished in the last 24 hours/;
const answer = vi.hoisted(() => vi.fn());
vi.mock("@tanstack/react-router", async (original) => ({
  ...(await original<typeof import("@tanstack/react-router")>()),
  Link: ({ children }: { children: ReactNode }) => <a href="/">{children}</a>,
}));
vi.mock("@/hooks/api/use-analytics", () => ({
  runsOverviewQueryOptions: () => ({
    queryKey: ["analytics"],
    queryFn: answer,
    retry: false,
  }),
}));
vi.mock("@/components/charts/column-chart", () => ({
  ColumnChart: () => <p>chart</p>,
}));
vi.mock("@/hooks/api/use-dashboard", () => ({
  statsQueryOptions: () => ({
    queryKey: ["stats"],
    queryFn: () => ({ queued: 3, running: 0, scheduled: 0 }),
  }),
}));
vi.mock("@/components/dashboard/failing-now-card", () => ({
  default: () => <p>failures</p>,
}));
vi.mock("@/components/dashboard/recent-runs-table", () => ({
  default: () => <p>recent runs</p>,
}));
vi.mock("@/components/dashboard/project-cost-card", () => ({
  default: () => <p>project costs</p>,
}));
vi.mock("@/components/common/no-project-state", () => ({
  default: () => <p>no project</p>,
}));

const show = ({
  activeProjectId = "project",
  canReadUsage = true,
}: {
  activeProjectId?: string | null;
  canReadUsage?: boolean;
} = {}) =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      <DashboardContent
        activeProjectId={activeProjectId}
        canReadUsage={canReadUsage}
        user={{ id: "user" } as AuthUser}
      />
    </QueryClientProvider>
  );

const failure = (status: number, code: string) =>
  new Error(
    apiFailureMessage(
      "GET",
      "/v2/analytics/runs-over-time",
      status,
      JSON.stringify({ code, message: "why" })
    )
  );

const bucket = (completed: number, failed: number) =>
  runBucket({
    period: "2026-03-10T02:00:00Z",
    completed,
    failed,
    timed_out: 0,
    total: completed + failed,
  });

const overview = (part: Partial<RunsOverview>): RunsOverview => ({
  period: "24h",
  bucket: "hour",
  buckets: [],
  previous: [],
  durations: null,
  previousDurations: null,
  ...part,
});

describe("DashboardContent", () => {
  afterEach(() => {
    cleanup();
    answer.mockReset();
  });

  it("INS-024 without ClickHouse says so once and shows no number it does not have", async () => {
    answer.mockRejectedValue(failure(503, "analytics_not_configured"));
    show();
    expect(await screen.findByText("Analytics need ClickHouse")).toBeTruthy();
    expect(screen.queryByText("Success rate")).toBeNull();
    expect(screen.queryByText("0.0%")).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(screen.getByText("failures")).toBeTruthy();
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
    show({ canReadUsage });
    expect(screen.queryByText("project costs") !== null).toBe(canReadUsage);
  });

  it("shows the numbers of an answer and how they moved", async () => {
    answer.mockResolvedValue(
      overview({
        buckets: [bucket(9, 1)],
        previous: [bucket(8, 0)],
        durations: { avg: 1000, p95: 3000, p99: 4000 },
      })
    );
    show();
    expect(await screen.findByText("90.0%")).toBeTruthy();
    expect(screen.getByText("-10.0 pts")).toBeTruthy();
    expect(screen.getByText("+1")).toBeTruthy();
    expect(screen.getByText("+25%")).toBeTruthy();
  });

  it("claims no rate and no change for a project without runs", async () => {
    answer.mockResolvedValue(overview({}));
    show();
    expect(await screen.findByText("No runs")).toBeTruthy();
    expect(screen.getByText(NO_RUNS)).toBeTruthy();
    expect(screen.queryByText("0.0%")).toBeNull();
    expect(screen.queryByText("No change")).toBeNull();
  });

  it("asks for a project before it shows anything", () => {
    show({ activeProjectId: null });
    expect(screen.getByText("no project")).toBeTruthy();
    expect(answer).not.toHaveBeenCalled();
  });
});
