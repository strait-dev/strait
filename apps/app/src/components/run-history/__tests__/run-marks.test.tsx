import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
} from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { withHistory } from "../columns";
import type { HistoryRun } from "../history";
import { RunMarks } from "../run-marks";

const navigate = vi.fn();
vi.mock("@tanstack/react-router", () => ({
  Link: () => null,
  useNavigate: () => navigate,
}));

afterEach(() => {
  cleanup();
  navigate.mockClear();
});

const runs: HistoryRun[] = [
  {
    id: "new",
    status: "failed",
    created_at: "2026-01-02T00:00:00Z",
    started_at: "2026-01-02T00:00:00Z",
    finished_at: "2026-01-02T00:00:02Z",
    error: "boom",
  },
  { id: "old", status: "queued", created_at: "2026-01-01T00:00:00Z" },
];

describe("the marks of the last runs", () => {
  it("run from the oldest to the newest and say their status in words", () => {
    render(<RunMarks label="Last 2 runs" runs={runs} />);
    const [old, newest] = screen.getAllByRole("link");
    expect(old.getAttribute("aria-label")).toContain("Queued, no duration, ");
    expect(newest.getAttribute("aria-label")).toContain("Failed, 2.0s, ");
  });

  it("are one stop of the Tab key, and the arrow keys move between them", () => {
    render(<RunMarks label="Last 2 runs" runs={runs} />);
    const marks = screen.getAllByRole("link");
    // jsdom lays nothing out, and a mark without a width is one that the page hides.
    for (const mark of marks) {
      Object.defineProperty(mark, "offsetWidth", { value: 8 });
    }
    const [old, newest] = marks;
    expect([old.tabIndex, newest.tabIndex]).toEqual([-1, 0]);
    act(() => newest.focus());
    fireEvent.keyDown(newest, { key: "ArrowLeft" });
    expect(document.activeElement).toBe(old);
    expect([old.tabIndex, newest.tabIndex]).toEqual([0, -1]);
  });

  it("open their run and not the row they are in", () => {
    const openRow = vi.fn();
    render(
      // biome-ignore lint/a11y: stands for the row of a table
      <div onClick={openRow}>
        <RunMarks label="Last 2 runs" runs={runs} />
      </div>
    );
    fireEvent.click(screen.getAllByRole("link")[1]);
    expect(navigate).toHaveBeenCalledWith({
      to: "/app/runs/$id",
      params: { id: "new" },
    });
    expect(openRow).not.toHaveBeenCalled();
  });
});

describe("the columns of a list with its history", () => {
  const columns: AppColumnDef<{ id: string }>[] = [
    { accessorKey: "id", header: "Name" },
    { id: "version", header: "Version" },
    { id: "actions", header: "" },
  ];
  const names = (list: AppColumnDef<{ id: string }>[]) =>
    list.map(({ header }) => header);

  it("come after the named column, and make room", () => {
    expect(
      names(withHistory(columns, { after: "id", without: ["version"] }))
    ).toEqual(["Name", "Last runs", "Succeeded", "Last run", ""]);
  });

  it("can be the marks alone", () => {
    expect(
      names(withHistory(columns, { after: "version", marksOnly: true }))
    ).toEqual(["Name", "Version", "Last runs", ""]);
  });
});
