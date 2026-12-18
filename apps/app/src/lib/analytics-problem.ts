import { apiErrorCode } from "@/lib/api-error-status";
import { shouldRetryQuery } from "@/lib/query-retry";

export type AnalyticsProblem = {
  title: string;
  message: string;
};

const PROBLEMS = new Map<string, AnalyticsProblem>(
  Object.entries({
    analytics_not_configured: {
      title: "Analytics need ClickHouse",
      message:
        "This installation runs without ClickHouse, so there is nothing to show here. Jobs, pipelines and workflows are not affected. Ask the person who runs it to turn ClickHouse on.",
    },
    analytics_unavailable: {
      title: "Analytics are unavailable",
      message:
        "ClickHouse does not answer right now. Your runs are not affected, and they show up here once it is back.",
    },
    analytics_timeout: {
      title: "Analytics took too long",
      message:
        "ClickHouse did not answer in time. Choose a shorter time window or try again.",
    },
  })
);

const FAILED: AnalyticsProblem = {
  title: "Analytics could not be loaded",
  message: "Something went wrong. Try again.",
};

/** Why an analytics request has no answer, in words for the page. */
export const analyticsProblem = (error: unknown): AnalyticsProblem =>
  PROBLEMS.get(apiErrorCode(error) ?? "") ?? FAILED;

/** An installation without ClickHouse is a choice, not a fault to report. */
export const isAnalyticsNotConfigured = (error: unknown): boolean =>
  apiErrorCode(error) === "analytics_not_configured";

/** The API has already waited for ClickHouse, so the page says so at once and leaves another try to the person. */
export const shouldRetryAnalytics = (
  failureCount: number,
  error: Error
): boolean =>
  !PROBLEMS.has(apiErrorCode(error) ?? "") &&
  shouldRetryQuery(failureCount, error);
