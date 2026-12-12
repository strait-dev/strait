import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RunIdCell } from "../run-id-cell";

const RUN_A = "019b3a4c-7d21-7c3e-8a10-5f2e9b6d41a7";
const RUN_B = "019b3a4c-7d22-7f90-9b44-0c81d7e3a25e";

describe("RunIdCell", () => {
  const writeText = vi.fn().mockResolvedValue(undefined);

  beforeEach(() => {
    writeText.mockClear();
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: { writeText },
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("shows the end of the id so runs from the same minute differ", () => {
    const { unmount } = render(<RunIdCell id={RUN_A} />);
    const first = screen.getByText(RUN_A.slice(-8)).textContent;
    unmount();
    render(<RunIdCell id={RUN_B} />);
    const second = screen.getByText(RUN_B.slice(-8)).textContent;

    expect(first).not.toBe(second);
    expect(screen.queryByText(RUN_B.slice(0, 8))).toBeNull();
  });

  it("keeps the full id on the visible short text", () => {
    render(<RunIdCell id={RUN_A} />);

    expect(screen.getByText(RUN_A.slice(-8)).getAttribute("title")).toBe(RUN_A);
  });

  it("copies the full id, not the short form", async () => {
    render(<RunIdCell id={RUN_A} />);

    fireEvent.click(screen.getByRole("button", { name: "Copy ID" }));

    await waitFor(() => expect(writeText).toHaveBeenCalledWith(RUN_A));
    expect(writeText).toHaveBeenCalledTimes(1);
  });
});
