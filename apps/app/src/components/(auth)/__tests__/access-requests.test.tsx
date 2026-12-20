import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import CliSignInRequest from "@/components/(auth)/cli-sign-in-request";
import ConsentRequest from "@/components/(auth)/consent-request";
import { CLI_KEY_PERMISSIONS } from "@/lib/cli-key-permissions";
import { SCOPE_DESCRIPTIONS } from "@/lib/oauth-scopes";

afterEach(cleanup);

const pageText = () => document.body.textContent ?? "";

describe("ConsentRequest", () => {
  const show = (scopes: string[]) => {
    const onAnswer = vi.fn();
    render(
      <ConsentRequest
        error={null}
        onAnswer={onAnswer}
        request={{
          clientName: "Reports",
          redirectHost: "reports.example.com",
          scopes,
        }}
        status="idle"
      />
    );
    return onAnswer;
  };

  it("shows every scope in plain words, and an unknown one by its name", () => {
    show(["openid", "profile", "email", "offline_access", "jobs:read", "new"]);
    for (const words of [
      "Know which account is yours",
      "View your name and picture",
      "View your email address",
      "Keep access while you are away",
      "View jobs",
      "new",
    ]) {
      expect(screen.getByText(words).textContent).toBe(words);
    }
  });

  it("names the app and the host that gets the access", () => {
    const onAnswer = show(["openid"]);
    expect(pageText()).toContain('"Reports" wants access');
    expect(pageText()).toContain("Access goes to reports.example.com");
    fireEvent.click(screen.getByRole("button", { name: "Deny" }));
    fireEvent.click(screen.getByRole("button", { name: "Authorize" }));
    expect(onAnswer.mock.calls).toEqual([[false], [true]]);
  });
});

describe("CliSignInRequest", () => {
  it("names the project, its organization and all that the key may do", () => {
    const onApprove = vi.fn();
    render(
      <CliSignInRequest
        approving={false}
        code="ABCD-1234"
        error={null}
        onApprove={onApprove}
        onDeny={vi.fn()}
        organizationName="Acme"
        projectName="Payments"
      />
    );
    expect(pageText()).toContain("ABCD-1234");
    expect(pageText()).toContain("ProjectPayments");
    expect(pageText()).toContain("OrganizationAcme");
    const listed = screen
      .getAllByRole("listitem")
      .map(({ textContent }) => textContent);
    expect(listed.sort()).toEqual(
      CLI_KEY_PERMISSIONS.map((name) => SCOPE_DESCRIPTIONS[name]?.label).sort()
    );
    fireEvent.click(screen.getByRole("button", { name: "Authorize" }));
    expect(onApprove).toHaveBeenCalledOnce();
  });
});
