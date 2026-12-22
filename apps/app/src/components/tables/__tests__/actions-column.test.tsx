import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type { AppCellContext } from "@/hooks/use-app-react-table";
import { EyeIcon } from "@/lib/icons";
import { createActionsColumn } from "../shared-columns";

type Thing = { paused: boolean };

function showMenuOf(
  thing: Thing,
  actions: Parameters<typeof createActionsColumn<Thing>>[0]
) {
  const column = createActionsColumn<Thing>(actions);
  const { cell } = column;
  if (typeof cell !== "function") {
    throw new Error("the actions column has no cell renderer");
  }
  const context = {
    column: { columnDef: column },
    row: { original: thing },
  } as unknown as AppCellContext<Thing>;
  const onRowClick = vi.fn();
  render(
    // biome-ignore lint/a11y/useKeyWithClickEvents lint/a11y/noNoninteractiveElementInteractions lint/a11y/noStaticElementInteractions: stands for the row that opens a page
    <div onClick={onRowClick}>{cell(context)}</div>
  );
  return onRowClick;
}

describe("actions column", () => {
  it("runs the chosen action once and does not open the row", async () => {
    const onClick = vi.fn();
    const onRowClick = showMenuOf({ paused: false }, [
      { label: "View", icon: EyeIcon, onClick },
    ]);

    fireEvent.click(screen.getByRole("button", { name: "Row actions" }));
    fireEvent.click(await screen.findByRole("menuitem", { name: "View" }));

    await waitFor(() => expect(onClick).toHaveBeenCalledOnce());
    expect(onClick).toHaveBeenCalledWith({ original: { paused: false } });
    expect(onRowClick).not.toHaveBeenCalled();
  });

  it("leaves out what the person may not do and what the row does not have", async () => {
    showMenuOf({ paused: true }, [
      { label: "View", icon: EyeIcon, onClick: vi.fn() },
      { label: "Delete", hidden: true, icon: EyeIcon, onClick: vi.fn() },
      {
        label: "Pause",
        icon: EyeIcon,
        isAvailable: ({ paused }) => !paused,
        onClick: vi.fn(),
      },
    ]);

    fireEvent.click(screen.getByRole("button", { name: "Row actions" }));
    await screen.findByRole("menuitem", { name: "View" });
    expect(screen.getAllByRole("menuitem")).toHaveLength(1);
  });

  it("shows no menu for a row without an action", () => {
    showMenuOf({ paused: true }, [
      {
        label: "Pause",
        icon: EyeIcon,
        isAvailable: ({ paused }) => !paused,
        onClick: vi.fn(),
      },
    ]);
    expect(screen.queryByRole("button")).toBeNull();
  });
});
