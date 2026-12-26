import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { GraphModel } from "@/components/run-graph/model";

const models: GraphModel[] = [];
vi.mock("@/components/run-graph/run-graph", () => ({
  RunGraphView: ({ model }: { model: GraphModel }) => {
    models.push(model);
    return <div data-testid="flow">{model.nodes.length}</div>;
  },
}));

import PipelineDAGFlow from "../pipeline-dag-flow";

const buildSteps = () => [
  {
    id: "fetch",
    name: "fetch",
    type: "job",
    status: "pending",
    dependencies: [],
  },
  {
    id: "load",
    name: "load",
    type: "job",
    status: "pending",
    dependencies: ["fetch"],
  },
];

describe("PipelineDAGFlow", () => {
  afterEach(cleanup);

  it("keeps one graph for a steps array that is rebuilt on every render", () => {
    // WF-DAG-001: the pipeline page maps API steps into a new array on each
    // render. A new graph each time would lay it out and move it again.
    const { rerender } = render(<PipelineDAGFlow steps={buildSteps()} />);
    rerender(<PipelineDAGFlow steps={buildSteps()} />);

    expect(screen.getByTestId("flow").textContent).toBe("2");
    expect(new Set(models).size).toBe(1);
  });

  it("says the order of the steps in words", () => {
    render(<PipelineDAGFlow steps={buildSteps()} />);

    expect(
      screen.getAllByRole("listitem").map(({ textContent }) => textContent)
    ).toEqual(["fetch, Job, first", "load, Job, after fetch"]);
  });

  it("shows the empty state when there are no steps", () => {
    render(<PipelineDAGFlow steps={[]} />);

    expect(screen.getByText("No steps to display")).toBeTruthy();
  });
});
