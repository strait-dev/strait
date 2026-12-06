import { describe, expect, it } from "vitest";
import { FeedbackFormSchema, SupportFormSchema } from "@/lib/schema";

const validEmail = "user@example.com";

describe("FeedbackFormSchema", () => {
  it("accepts known subjects and bounded messages", () => {
    const result = FeedbackFormSchema.safeParse({
      email: validEmail,
      subject: "feedback",
      message: "This is useful feedback.",
    });

    expect(result.success).toBe(true);
  });

  it("rejects unexpected subjects and oversized messages", () => {
    expect(
      FeedbackFormSchema.safeParse({
        email: validEmail,
        subject: "../admin",
        message: "This is useful feedback.",
      }).success
    ).toBe(false);

    expect(
      FeedbackFormSchema.safeParse({
        email: validEmail,
        subject: "bug",
        message: "a".repeat(4001),
      }).success
    ).toBe(false);
  });
});

describe("SupportFormSchema", () => {
  const validSupportPayload = {
    email: validEmail,
    subject: "technical",
    priority: "medium",
    environment: "production",
    message: "The dashboard is not updating correctly.",
    steps_to_reproduce: "Open the dashboard and wait for a refresh.",
    expected_result: "The chart should show the latest workflow step.",
    actual_result: "The chart remains stuck on the previous step.",
  };

  it("accepts bounded support requests", () => {
    expect(SupportFormSchema.safeParse(validSupportPayload).success).toBe(true);
  });

  it("rejects invalid enum values and oversized details", () => {
    expect(
      SupportFormSchema.safeParse({
        ...validSupportPayload,
        priority: "urgent",
      }).success
    ).toBe(false);

    expect(
      SupportFormSchema.safeParse({
        ...validSupportPayload,
        message: "a".repeat(4001),
      }).success
    ).toBe(false);
  });
});
