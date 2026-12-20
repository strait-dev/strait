import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import DecideForm from "@/components/approvals/decide-form";
import type { Approval } from "@/hooks/api/types";

const approval = (over: Partial<Approval> = {}): Approval => ({
  id: "a1",
  project_id: "p1",
  run_id: "r1",
  status: "pending",
  lapsed: false,
  summary: "Send the invoice",
  approvers: ["u1"],
  requested_at: "2026-01-01T00:00:00Z",
  can_approve: true,
  can_reject: true,
  reason_codes: {
    approve: ["approved_after_review"],
    reject: ["too_risky"],
  },
  ...over,
});

describe("DecideForm", () => {
  afterEach(cleanup);

  it("sends the verdict, the reason and the trimmed note once", () => {
    const onAnswer = vi.fn();
    render(
      <DecideForm approval={approval()} isPending={false} onAnswer={onAnswer} />
    );

    fireEvent.click(screen.getByRole("radio", { name: "Approve" }));
    fireEvent.change(screen.getByLabelText("Reason"), {
      target: { value: "approved_after_review" },
    });
    fireEvent.change(screen.getByLabelText("Note (optional)"), {
      target: { value: "  Checked the amount  " },
    });
    fireEvent.click(screen.getByRole("button", { name: "Approve" }));

    expect(onAnswer.mock.calls).toEqual([
      [
        {
          verdict: "approve",
          reason_code: "approved_after_review",
          note: "Checked the amount",
        },
      ],
    ]);
  });

  it("forgets the reason when the verdict changes", () => {
    const onAnswer = vi.fn();
    render(
      <DecideForm approval={approval()} isPending={false} onAnswer={onAnswer} />
    );

    fireEvent.click(screen.getByRole("radio", { name: "Approve" }));
    fireEvent.change(screen.getByLabelText("Reason"), {
      target: { value: "approved_after_review" },
    });
    fireEvent.click(screen.getByRole("radio", { name: "Reject" }));
    fireEvent.click(screen.getByRole("button", { name: "Reject" }));

    expect(onAnswer).not.toHaveBeenCalled();
    expect(screen.getByText("Choose a reason.")).toBeTruthy();
  });

  it("takes no second answer while the first is on its way", () => {
    render(<DecideForm approval={approval()} isPending onAnswer={vi.fn()} />);

    expect(
      screen.getByRole("button", { name: "Sending…" }).hasAttribute("disabled")
    ).toBe(true);
  });
});
