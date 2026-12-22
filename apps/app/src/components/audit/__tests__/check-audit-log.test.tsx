import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { AuditCheckResult } from "../check-audit-log";

const check = { project_id: "prj_1", events_checked: 1200, valid: true };

describe("AuditCheckResult", () => {
  afterEach(cleanup);

  it("says that nothing was changed", () => {
    render(<AuditCheckResult check={check} />);

    expect(screen.getByText("The log is intact")).toBeTruthy();
    expect(
      screen.getByText("1,200 entries checked", { exact: false })
    ).toBeTruthy();
  });

  it("names the entry where the log breaks", () => {
    render(
      <AuditCheckResult
        check={{ ...check, valid: false, broken_at_id: "rec_9" }}
      />
    );

    expect(screen.getByRole("alert").textContent).toContain("rec_9");
    expect(screen.queryByText("The log is intact")).toBeNull();
  });
});
