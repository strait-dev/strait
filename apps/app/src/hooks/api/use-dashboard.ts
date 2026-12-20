import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import {
  isAnalyticsNotConfigured,
  shouldRetryAnalytics,
} from "@/lib/analytics-problem";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const fetchStats = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(apiEffect("GET", "/v2/stats"));
  });

const fetchAnalytics = createServerFn({ method: "GET" })
  .validator((data: { periodHours?: number }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/performance", {
        query: { period_hours: data.periodHours },
      }),
      isAnalyticsNotConfigured
    );
  });

export const statsQueryOptions = () =>
  queryOptions({
    queryKey: ["stats"],
    queryFn: () => fetchStats(),
    staleTime: 60_000,
  });

export const analyticsQueryOptions = (periodHours = 24) =>
  queryOptions({
    queryKey: ["analytics", { periodHours }],
    queryFn: () => fetchAnalytics({ data: { periodHours } }),
    retry: shouldRetryAnalytics,
    staleTime: 60_000,
  });
