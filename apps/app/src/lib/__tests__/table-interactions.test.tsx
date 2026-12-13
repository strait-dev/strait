import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { useInteractiveRowClickGuard } from "../table-interactions";

function Grid({
  onCheck,
  onRow,
}: {
  onCheck: () => void;
  onRow: (id: string) => void;
}) {
  const guard = useInteractiveRowClickGuard();
  const handleRow = guard.guardRowClick(onRow);
  return (
    <section aria-label="Rows" onClickCapture={guard.onClickCapture}>
      <table>
        <tbody>
          <tr onClick={() => handleRow("row-1")}>
            <td>
              <input aria-label="select" onChange={onCheck} type="checkbox" />
            </td>
            <td>
              <a href="#detail">open detail</a>
            </td>
            <td>plain cell</td>
          </tr>
        </tbody>
      </table>
    </section>
  );
}

describe("useInteractiveRowClickGuard", () => {
  it("lets a checkbox in the row handle its own click without opening the row", () => {
    const onCheck = vi.fn();
    const onRow = vi.fn();
    render(<Grid onCheck={onCheck} onRow={onRow} />);

    fireEvent.click(screen.getByRole("checkbox", { name: "select" }));

    expect(onCheck).toHaveBeenCalledTimes(1);
    expect(onRow).not.toHaveBeenCalled();
  });

  it("does not open the row when a link in it is clicked", () => {
    const onRow = vi.fn();
    render(<Grid onCheck={vi.fn()} onRow={onRow} />);

    fireEvent.click(screen.getByRole("link", { name: "open detail" }));

    expect(onRow).not.toHaveBeenCalled();
  });

  it("opens the row when a plain cell is clicked, also after an interactive click", () => {
    const onRow = vi.fn();
    render(<Grid onCheck={vi.fn()} onRow={onRow} />);

    fireEvent.click(screen.getByRole("checkbox", { name: "select" }));
    fireEvent.click(screen.getByText("plain cell"));

    expect(onRow).toHaveBeenCalledTimes(1);
    expect(onRow).toHaveBeenCalledWith("row-1");
  });
});
