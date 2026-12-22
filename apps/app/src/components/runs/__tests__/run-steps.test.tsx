import {
  cleanup,
  fireEvent,
  render,
  screen,
  within,
} from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { RunStep } from "@/hooks/api/types";
import { RunSteps } from "../run-steps";

vi.mock("@tanstack/react-router", () => ({
  Link: ({
    params,
    children,
  }: {
    params: { id: string };
    children: string;
  }) => <a href={`/app/runs/${params.id}`}>{children}</a>,
}));

const RESERVE_ROW = /^reserve.*2\.0s$/;
const CHARGE_ROW = /^charge.*5\.0s$/;
const NO_DURATION = /-$/;
const at = (seconds: number) =>
  new Date(Date.UTC(2026, 0, 1, 0, 0, seconds)).toISOString();
const run = {
  status: "completed" as const,
  started_at: at(0),
  finished_at: at(10),
};
const workflow = (
  fields: Partial<NonNullable<RunStep["workflow"]>> = {}
): RunStep["workflow"] => ({
  kind: "run",
  counter: 0,
  child_run_id: null,
  timed_out: false,
  ...fields,
});
const step = (step_ref: string, fields: Partial<RunStep> = {}): RunStep => ({
  id: step_ref,
  run_id: "r1",
  step_ref,
  status: "completed",
  attempt: 1,
  started_at: at(0),
  finished_at: at(2),
  workflow: workflow(),
  ...fields,
});
const rows = () => screen.getAllByRole("listitem");

describe("RunSteps", () => {
  afterEach(cleanup);

  it("lists the steps in the order they started, with how long each took", () => {
    render(
      <RunSteps
        run={run}
        steps={[
          step("charge", { started_at: at(5), finished_at: at(10) }),
          step("reserve"),
        ]}
      />
    );

    expect(rows().map((row) => row.textContent)).toEqual([
      expect.stringMatching(RESERVE_ROW),
      expect.stringMatching(CHARGE_ROW),
    ]);
    expect(
      within(rows()[1] as HTMLElement).getByTestId("step-bar").style.width
    ).toBe("50%");
  });

  it("shows the saved result and the run of a step once it is opened", () => {
    render(
      <RunSteps
        run={run}
        steps={[
          step("ship", {
            output: { parcel: 7 },
            workflow: workflow({ kind: "invoke", child_run_id: "child-1" }),
          }),
        ]}
      />
    );
    expect(screen.queryByText("Saved result")).toBeNull();

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("Saved result")).toBeTruthy();
    expect(screen.getByRole("link").getAttribute("href")).toBe(
      "/app/runs/child-1"
    );
  });

  it("says which try a step is on, when it runs again and what went wrong", () => {
    render(
      <RunSteps
        run={{ status: "waiting", started_at: at(0) }}
        steps={[
          step("charge", {
            status: "running",
            attempt: 3,
            finished_at: undefined,
            error: "card declined",
            workflow: workflow({ next_try_at: at(30) }),
          }),
        ]}
      />
    );

    expect(rows()[0]?.textContent).toContain("try 3");
    expect(rows()[0]?.textContent).toContain("next try");
    fireEvent.click(screen.getByRole("button"));
    expect(screen.getByText("card declined")).toBeTruthy();
  });

  it("gives no duration to a step whose end is not known", () => {
    render(
      <RunSteps run={run} steps={[step("both", { finished_at: undefined })]} />
    );

    expect(rows()[0]?.textContent).toMatch(NO_DURATION);
  });

  it("says when there are more steps than it shows", () => {
    render(<RunSteps hasMore run={run} steps={[step("a")]} />);

    expect(
      screen.getByText("This run has more steps than the 1 shown here.")
    ).toBeTruthy();
  });
});
