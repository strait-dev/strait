import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { ResourceGrid } from "@/components/common/resource-grid";
import { EyeIcon } from "@/lib/icons";
import { createActionsColumn } from "../shared-columns";

// The grid measures itself, and jsdom has nothing to measure with.
vi.stubGlobal(
  "ResizeObserver",
  class {
    observe = vi.fn();
    unobserve = vi.fn();
    disconnect = vi.fn();
  }
);
vi.stubGlobal("matchMedia", () => ({
  addEventListener: vi.fn(),
  matches: false,
  removeEventListener: vi.fn(),
}));

const page = (status: string, onClick: () => void) => (
  <ResourceGrid
    columns={[
      { accessorKey: "status", header: "Status" },
      createActionsColumn<{ id: string; status: string }>([
        { label: "Pause", icon: EyeIcon, onClick },
      ]),
    ]}
    empty={{ icon: EyeIcon, title: "None", description: "None" }}
    label="Things"
    rows={[{ id: "1", status }]}
  />
);

describe("an open row menu", () => {
  it("stays open while the page reads its rows again, and runs the newest action", async () => {
    const before = vi.fn();
    const after = vi.fn();
    const view = render(page("running", before));
    fireEvent.click(screen.getByRole("button", { name: "Row actions" }));
    const item = await screen.findByRole("menuitem", { name: "Pause" });

    view.rerender(page("done", after));

    expect(screen.getByText("done")).toBeTruthy();
    expect(screen.getByRole("menuitem", { name: "Pause" })).toBe(item);
    fireEvent.click(item);
    expect(after).toHaveBeenCalledOnce();
    expect(before).not.toHaveBeenCalled();
  });
});
