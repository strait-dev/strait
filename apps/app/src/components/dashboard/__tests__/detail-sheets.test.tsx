import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Job, Pipeline } from "@/hooks/api/types";
import JobDetailSheet from "../job-detail-sheet";
import PipelineDetailSheet from "../pipeline-detail-sheet";

const runs = vi.hoisted(() => vi.fn());
const steps = vi.hoisted(() => vi.fn());

vi.mock("@/hooks/api/use-runs", () => ({
  runsQueryOptions: (search: { target_id: string }) => ({
    queryKey: ["runs", search],
    queryFn: () => runs(search),
    retry: false,
  }),
}));
vi.mock("@/hooks/api/use-pipelines", () => ({
  pipelineStepsQueryOptions: (id: string) => ({
    queryKey: ["steps", id],
    queryFn: () => steps(id),
    retry: false,
  }),
  useTriggerPipeline: () => ({ mutate: vi.fn(), isPending: false }),
}));
vi.mock("@/hooks/api/use-jobs", () => ({
  useTriggerJob: () => ({ mutate: vi.fn(), isPending: false }),
}));
vi.mock("@tanstack/react-router", () => ({
  Link: ({ children, title }: { children?: ReactNode; title?: string }) => (
    <a href="/" title={title}>
      {children}
    </a>
  ),
  useNavigate: () => vi.fn(),
}));

const job = {
  id: "job_1",
  name: "send-receipt",
  enabled: true,
  max_attempts: 3,
  timeout_secs: 10,
} as Job;
const pipeline = {
  id: "pipe_1",
  name: "checkout",
  enabled: true,
  version: 2,
} as Pipeline;
const run = {
  id: "run_01mafr0txkegzs7b9054b6dbm7",
  status: "completed",
  created_at: "2026-01-01T00:00:00Z",
};

const show = (sheet: ReactNode) =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      {sheet}
    </QueryClientProvider>
  );

describe("detail sheets", () => {
  afterEach(() => {
    cleanup();
    runs.mockReset();
    steps.mockReset();
  });

  it("shows the runs of the job, not sample runs", async () => {
    runs.mockResolvedValue({ data: [run] });
    show(<JobDetailSheet job={job} onOpenChange={vi.fn()} open />);

    expect(await screen.findByTitle(run.id)).toBeTruthy();
    expect(runs).toHaveBeenCalledWith(
      expect.objectContaining({ target_id: "job_1" })
    );
    expect(screen.queryByText("run_1")).toBeNull();
    expect(screen.queryByText("98.2%")).toBeNull();
  });

  it("says that a job has no runs yet", async () => {
    runs.mockResolvedValue({ data: [] });
    show(<JobDetailSheet job={job} onOpenChange={vi.fn()} open />);

    expect(await screen.findByText("No runs yet.")).toBeTruthy();
  });

  it("says that the runs could not be loaded, which is not the same as no runs", async () => {
    runs.mockRejectedValue(new Error("down"));
    show(<JobDetailSheet job={job} onOpenChange={vi.fn()} open />);

    expect(
      await screen.findByText("The runs could not be loaded.")
    ).toBeTruthy();
  });

  it("shows the steps of the pipeline, not sample steps", async () => {
    runs.mockResolvedValue({ data: [] });
    steps.mockResolvedValue([
      { id: "s1", step_ref: "charge", step_type: "wait_for_event" },
    ]);
    show(
      <PipelineDetailSheet onOpenChange={vi.fn()} open pipeline={pipeline} />
    );

    expect(await screen.findByText("charge")).toBeTruthy();
    expect(screen.getByText("wait for event")).toBeTruthy();
    expect(steps).toHaveBeenCalledWith("pipe_1");
    expect(screen.queryByText("process-payment")).toBeNull();
  });
});
