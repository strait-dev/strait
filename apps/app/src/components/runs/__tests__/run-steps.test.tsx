import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { at, run, step, workflow } from "@/components/run-graph/__tests__/data";
import { workflowGraph } from "@/components/run-graph/model";
import { RunSteps, timelineNodes } from "../run-steps";

const RESERVE_ROW = /^reserveCompleted.*2\.0s$/;
const CHARGE_ROW = /^chargeCompleted.*5\.0s$/;
const NO_DURATION = /Completed$/;
const rows = () => screen.getAllByRole("listitem");
const show = (
  steps: Parameters<typeof workflowGraph>[1],
  fields: Parameters<typeof run>[0] = {},
  props: { hasMore?: boolean; onSelect?: (id: string) => void } = {}
) => {
  const shown = run({ kind: "workflow", ...fields });
  const { nodes } = workflowGraph(shown, steps);
  render(
    <RunSteps
      hasMore={props.hasMore}
      nodes={timelineNodes(nodes)}
      onSelect={props.onSelect ?? vi.fn()}
      run={shown}
    />
  );
};

describe("RunSteps", () => {
  afterEach(cleanup);

  it("lists the steps in the order they started, with how long each took", () => {
    show([
      step("charge", { started_at: at(5), finished_at: at(10) }),
      step("reserve"),
    ]);

    expect(rows().map((row) => row.textContent)).toEqual([
      expect.stringMatching(RESERVE_ROW),
      expect.stringMatching(CHARGE_ROW),
    ]);
    expect(
      screen.getAllByTestId("step-bar").map(({ style }) => style.width)
    ).toEqual(["20%", "50%"]);
  });

  it("selects the step of a row", () => {
    const onSelect = vi.fn();
    show([step("ship")], {}, { onSelect });

    fireEvent.click(screen.getByRole("button"));

    expect(onSelect).toHaveBeenCalledWith("ship");
  });

  it("says which try a step is on and when it runs again", () => {
    show(
      [
        step("charge", {
          status: "running",
          attempt: 3,
          finished_at: undefined,
          workflow: workflow({ next_try_at: at(30) }),
        }),
      ],
      { status: "waiting", finished_at: undefined }
    );

    expect(rows()[0]?.textContent).toContain("Waits to retry");
    expect(rows()[0]?.textContent).toContain("try 3");
    expect(rows()[0]?.textContent).toContain("next try");
  });

  it("gives no duration to a step whose end is not known", () => {
    show([step("both", { finished_at: undefined })]);

    expect(rows()[0]?.textContent).toMatch(NO_DURATION);
  });

  it("says when there are more steps than it shows", () => {
    show([step("a")], {}, { hasMore: true });

    expect(
      screen.getByText("This run has more steps than the 1 shown here.")
    ).toBeTruthy();
  });
});
