import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@xyflow/react", async () => {
  const React = await import("react");
  const useListState = <T,>(initial: T[]) => {
    const [items, setItems] = React.useState(initial);
    return [items, setItems, () => undefined] as const;
  };
  return {
    Background: () => null,
    Controls: () => null,
    Handle: () => null,
    Position: { Top: "top", Bottom: "bottom" },
    ReactFlow: ({ nodes }: { nodes: unknown[] }) => (
      <div data-testid="flow">{nodes.length}</div>
    ),
    useEdgesState: useListState,
    useNodesState: useListState,
  };
});

import WorkflowDAGFlow from "../workflow-dag-flow";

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

describe("WorkflowDAGFlow", () => {
  it("renders a graph from a steps array that is rebuilt on every render", () => {
    // WF-DAG-001: the workflow page maps API steps into a new array on each
    // render. Rebuilding the graph from that identity re-ran the sync effect
    // on every commit and crashed the tab with React error 185.
    const { rerender } = render(<WorkflowDAGFlow steps={buildSteps()} />);
    rerender(<WorkflowDAGFlow steps={buildSteps()} />);

    expect(screen.getByTestId("flow").textContent).toBe("2");
  });

  it("shows the empty state when there are no steps", () => {
    render(<WorkflowDAGFlow steps={[]} />);

    expect(screen.getByText("No steps to display")).toBeTruthy();
  });
});
