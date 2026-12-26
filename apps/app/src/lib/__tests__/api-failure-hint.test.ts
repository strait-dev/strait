import { describe, expect, it } from "vitest";
import { apiFailureHint, apiFailureMessage } from "@/lib/api-error-status";

const failure = (status: number, message: string, retryAfter?: string) =>
  new Error(
    apiFailureMessage(
      "POST",
      "/v2/secrets",
      status,
      JSON.stringify({ code: "some_code", message }),
      retryAfter
    )
  );

describe("apiFailureHint", () => {
  it.each([
    ["what the API says is wrong", failure(409, "slug in use"), "slug in use"],
    [
      "when to try again",
      failure(429, "rate limited", "60"),
      "Try again in 60 seconds.",
    ],
    [
      "nothing of a failure inside the API",
      failure(500, "pq: boom"),
      undefined,
    ],
    ["nothing of another error", new Error("boom"), undefined],
  ])("tells %s", (_, error, hint) => {
    expect(apiFailureHint(error)).toBe(hint);
  });
});
