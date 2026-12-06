import { describe, expect, it } from "vitest";
import {
  confirmAccountEmail,
  feedbackEmail,
  magicLinkEmail,
  organizationInviteEmail,
  organizationVerificationCodeEmail,
  resetPasswordEmail,
  supportEmail,
} from "@/lib/emails";

describe("dashboard emails", () => {
  it("renders the verification link in html and text", () => {
    const { html, text } = confirmAccountEmail({
      name: "Ada",
      url: "https://app.example.com/verify?token=abc",
    });

    expect(html).toContain('href="https://app.example.com/verify?token=abc"');
    expect(text).toContain("https://app.example.com/verify?token=abc");
    expect(text).toContain("Hi Ada,");
  });

  it("escapes interpolated values in html", () => {
    const { html } = organizationInviteEmail({
      name: "<script>alert(1)</script>",
      orgName: 'Acme "Co" & Sons',
      inviteLink: "https://app.example.com/invitation/1",
    });

    expect(html).not.toContain("<script>");
    expect(html).toContain("&lt;script&gt;");
    expect(html).toContain("Acme &quot;Co&quot; &amp; Sons");
  });

  it("drops links that are not http or https", () => {
    const { html } = resetPasswordEmail({
      name: null,
      url: "javascript:alert(1)",
    });

    expect(html).not.toContain("javascript:");
    expect(html).toContain('href="#"');
  });

  it("includes the sign-in address and link for magic links", () => {
    const { html, text } = magicLinkEmail({
      email: "ada@example.com",
      url: "https://app.example.com/magic?token=t",
    });

    expect(text).toContain("ada@example.com");
    expect(html).toContain("https://app.example.com/magic?token=t");
  });

  it("includes the deletion code", () => {
    const { text } = organizationVerificationCodeEmail({
      name: "Ada",
      organizationName: "Acme",
      verificationCode: "123456",
    });

    expect(text).toContain("123456");
    expect(text).toContain("Acme");
  });

  it("includes the sender details in help emails", () => {
    const sender = {
      email: "ada@example.com",
      name: "Ada",
      date: "January 01, 2026",
      createdAt: "December 01, 2025",
      lastLogin: "January 01, 2026",
    };

    const feedback = feedbackEmail({
      ...sender,
      subject: "feedback",
      message: "The dashboard is great.",
    });
    expect(feedback.text).toContain("ada@example.com");
    expect(feedback.text).toContain("The dashboard is great.");

    const support = supportEmail({
      ...sender,
      subject: "technical",
      priority: "high",
      environment: "production",
      message: "Something broke.",
      steps_to_reproduce: "Open the page.",
      expected_result: "It loads.",
      actual_result: "It does not load.",
    });
    expect(support.text).toContain("Priority: high");
    expect(support.text).toContain("Actual result: It does not load.");
  });
});
