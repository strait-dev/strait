import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { SearchIcon } from "@/lib/icons";
import { TableEmpty } from "../table-empty";

describe("TableEmpty", () => {
  it("says how to start when there is nothing yet", () => {
    render(
      <TableEmpty
        description="Create one."
        icon={SearchIcon}
        title="No jobs yet"
      />
    );
    expect(screen.getByText("No jobs yet")).toBeTruthy();
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("offers a way back to every row when a filter hides them", () => {
    const onClearFilters = vi.fn();
    render(
      <TableEmpty
        description="Create one."
        icon={SearchIcon}
        onClearFilters={onClearFilters}
        title="No jobs yet"
      />
    );
    expect(screen.queryByText("No jobs yet")).toBeNull();
    screen.getByRole("button", { name: "Clear filters" }).click();
    expect(onClearFilters).toHaveBeenCalledOnce();
  });
});
