import { describe, expect, it } from "vitest";
import {
  approvalBadge,
  approvalViewFilter,
  approverLabel,
  isWaiting,
  reasonLabel,
} from "@/lib/approvals";

describe("approvals", () => {
  it("asks the API for the view the person picked", () => {
    expect(approvalViewFilter("waiting")).toEqual({ waiting: true });
    expect(approvalViewFilter("rejected")).toEqual({ status: "rejected" });
    expect(approvalViewFilter("all")).toEqual({});
  });

  it("reads an approval whose time has passed as expired", () => {
    const late = { status: "pending", lapsed: true } as const;
    expect(isWaiting(late)).toBe(false);
    expect(approvalBadge(late).label).toBe("Expired");
    expect(approvalBadge({ status: "approved", lapsed: true }).label).toBe(
      "Approved"
    );
  });

  it("names people, roles and groups, and shows the id of an unknown one", () => {
    const names = {
      people: new Map([["u1", "Ana"]]),
      roles: new Map([["r1", "Finance"]]),
    };
    expect(approverLabel("u1", names)).toBe("Ana");
    expect(approverLabel("u2", names)).toBe("u2");
    expect(approverLabel("role:r1", names)).toBe(
      "Everybody with the role Finance"
    );
    expect(approverLabel("any:admin", names)).toBe(
      "Every admin of the project"
    );
  });

  it("writes a reason code as words", () => {
    expect(reasonLabel("too_risky")).toBe("Too risky");
  });
});
