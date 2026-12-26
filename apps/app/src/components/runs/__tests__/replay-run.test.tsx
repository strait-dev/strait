import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { RunStep } from "@/hooks/api/types";
import { ReplayRun } from "../replay-run";

const mutate = vi.hoisted(() => vi.fn());

vi.mock("@/hooks/api/use-runs", () => ({
  useReplayRun: () => ({ mutate, isPending: false }),
}));
vi.mock("@tanstack/react-router", () => ({ useNavigate: () => vi.fn() }));

const step = (step_ref: string): RunStep => ({
  id: step_ref,
  run_id: "r1",
  step_ref,
  status: "completed",
  attempt: 1,
});
const ONE_STEP = /One step/;
const sent = () => mutate.mock.calls.map(([input]) => input);

describe("ReplayRun", () => {
  afterEach(() => {
    cleanup();
    mutate.mockClear();
  });

  it("replays a job run from the start without asking", () => {
    render(<ReplayRun run={{ id: "r1", kind: "job" }} steps={[]} />);

    fireEvent.click(screen.getByRole("button", { name: "Replay" }));

    expect(sent()).toEqual([{ run_id: "r1", from: { from: "start" } }]);
  });

  it("asks where a pipeline run starts and keeps what is done by default", () => {
    render(
      <ReplayRun run={{ id: "r1", kind: "pipeline" }} steps={[step("a")]} />
    );

    fireEvent.click(screen.getByRole("button", { name: "Replay" }));
    expect(mutate).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Start replay" }));

    expect(sent()).toEqual([{ run_id: "r1", from: { from: "unfinished" } }]);
  });

  it("replays from the chosen step", () => {
    render(
      <ReplayRun
        run={{ id: "r1", kind: "pipeline" }}
        steps={[step("a"), step("b")]}
      />
    );

    fireEvent.click(screen.getByRole("button", { name: "Replay" }));
    fireEvent.click(screen.getByRole("radio", { name: ONE_STEP }));
    fireEvent.change(screen.getByLabelText("Step"), { target: { value: "b" } });
    fireEvent.click(screen.getByRole("button", { name: "Start replay" }));

    expect(sent()).toEqual([
      { run_id: "r1", from: { from: "step", step: "b" } },
    ]);
  });
});
