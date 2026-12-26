import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { RunSummary } from "@/hooks/api/types";
import type { AppCellContext } from "@/hooks/use-app-react-table";
import { createDlqColumns } from "../dlq-columns";

const RUN_ID = "019b3a4c-7d21-7c3e-8a10-5f2e9b6d41a7";

function renderRunIdCell(id: string) {
  const column = createDlqColumns().find(
    (col) => "accessorKey" in col && col.accessorKey === "id"
  );
  const cell = column?.cell;
  if (typeof cell !== "function") {
    throw new Error("run id column has no cell renderer");
  }
  const context = {
    row: { original: { id } as RunSummary },
  } as unknown as AppCellContext<RunSummary>;
  return render(<div>{cell(context)}</div>);
}

describe("dlq run id column", () => {
  it("shows the end of the run id and keeps the full id on the control", () => {
    renderRunIdCell(RUN_ID);

    const button = screen.getByRole("button", { name: `View run ${RUN_ID}` });
    expect(button.textContent).toBe(RUN_ID.slice(-8));
    expect(button.getAttribute("title")).toBe(RUN_ID);
  });
});
