import { describe, expect, it } from "vitest";
import {
  analyticsProblem,
  isAnalyticsNotConfigured,
  shouldRetryAnalytics,
} from "@/lib/analytics-problem";
import { apiErrorCode, apiFailureMessage } from "@/lib/api-error-status";

const failure = (status: number, code: string, message = "why") =>
  new Error(
    apiFailureMessage(
      "GET",
      "/v1/analytics/costs/trends",
      status,
      JSON.stringify({ code, message })
    )
  );

describe("analyticsProblem", () => {
  it("INS-024 says that ClickHouse is needed", () => {
    const error = failure(503, "analytics_not_configured");
    expect(analyticsProblem(error)).toMatchObject({
      title: "Analytics need ClickHouse",
    });
    expect(isAnalyticsNotConfigured(error)).toBe(true);
    expect(shouldRetryAnalytics(0, error)).toBe(false);
  });

  it.each([
    [503, "analytics_unavailable", "Analytics are unavailable"],
    [504, "analytics_timeout", "Analytics took too long"],
  ])("INS-092 INS-025 a %i %s is named", (status, code, title) => {
    const error = failure(status, code);
    expect(analyticsProblem(error)).toMatchObject({ title });
    expect(isAnalyticsNotConfigured(error)).toBe(false);
    expect(shouldRetryAnalytics(0, error)).toBe(false);
  });

  it.each([
    failure(503, "service_unavailable"),
    failure(500, "toString"),
    new Error("fetch failed"),
  ])("any other failure is only a failure: %s", (error) => {
    expect(analyticsProblem(error).title).toBe("Analytics could not be loaded");
    expect(shouldRetryAnalytics(0, error)).toBe(true);
  });
});

describe("apiErrorCode", () => {
  it("reads no code from text that is not the answer of the API", () => {
    const text = '{"code":"analytics_not_configured"}';
    expect(apiErrorCode(new Error(text))).toBeUndefined();
    expect(
      apiErrorCode(new Error(apiFailureMessage("GET", "/v1/x", 502, "<html>")))
    ).toBeUndefined();
    expect(
      apiErrorCode(new Error(apiFailureMessage("GET", "/v1/x", 500, "null")))
    ).toBeUndefined();
  });
});
