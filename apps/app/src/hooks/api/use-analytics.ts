import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import {
  isAnalyticsNotConfigured,
  shouldRetryAnalytics,
} from "@/lib/analytics-problem";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

type CostTrendPoint = {
  date: string;
  amount_cents: number;
  run_count: number;
};

type TopCostEntry = {
  name: string;
  amount_cents: number;
};

type PerformancePoint = {
  date: string;
  success_rate: number;
  total_runs: number;
};

type AnalyticsWindow = { window?: string };

const MICRO_USD_PER_CENT = 10_000;
const WINDOW_DAYS: Record<string, number> = {
  "7d": 7,
  "30d": 30,
  "90d": 90,
};

function windowDays(window = "30d") {
  return WINDOW_DAYS[window] ?? WINDOW_DAYS["30d"];
}

function rangeParams(window?: string) {
  const to = new Date();
  const from = new Date(to);
  from.setUTCDate(from.getUTCDate() - windowDays(window));
  return {
    from: from.toISOString(),
    to: to.toISOString(),
  };
}

function periodHours(window?: string) {
  return windowDays(window) * 24;
}

function microUsdToCents(value: number) {
  return value / MICRO_USD_PER_CENT;
}

const fetchCostTrends = createServerFn({ method: "GET" })
  .validator((data: AnalyticsWindow) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<CostTrendPoint[]> => {
    await requireActiveProjectAccess(context);
    const response = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/cost-trends", {
        query: rangeParams(data.window),
      }),
      isAnalyticsNotConfigured
    );
    return response.data.map((point) => ({
      date: point.period,
      amount_cents: microUsdToCents(point.spend_microusd),
      run_count: point.run_count,
    }));
  });

const fetchTopCosts = createServerFn({ method: "GET" })
  .validator((data: AnalyticsWindow) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<TopCostEntry[]> => {
    await requireActiveProjectAccess(context);
    const response = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/top-costs", {
        query: rangeParams(data.window),
      }),
      isAnalyticsNotConfigured
    );
    return response.data.map((item) => ({
      name: item.name,
      amount_cents: microUsdToCents(item.cost_microusd),
    }));
  });

const fetchPerformance = createServerFn({ method: "GET" })
  .validator((data: AnalyticsWindow) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PerformancePoint[]> => {
    await requireActiveProjectAccess(context);
    const response = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/performance", {
        query: { period_hours: periodHours(data.window) },
      }),
      isAnalyticsNotConfigured
    );
    const throughput = response.throughput;
    const successRate = response.health_summary.success_rate;
    return [
      {
        date: data.window ?? "30d",
        success_rate: successRate <= 1 ? successRate * 100 : successRate,
        total_runs:
          throughput.completed +
          throughput.failed +
          throughput.timed_out +
          throughput.canceled,
      },
    ];
  });

export const costTrendsQueryOptions = (window = "30d") =>
  queryOptions({
    queryKey: ["analytics", "cost-trends", window],
    queryFn: () => fetchCostTrends({ data: { window } }),
    retry: shouldRetryAnalytics,
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const topCostsQueryOptions = (window = "30d") =>
  queryOptions({
    queryKey: ["analytics", "top-costs", window],
    queryFn: () => fetchTopCosts({ data: { window } }),
    retry: shouldRetryAnalytics,
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const performanceQueryOptions = (window = "30d") =>
  queryOptions({
    queryKey: ["analytics", "performance", window],
    queryFn: () => fetchPerformance({ data: { window } }),
    retry: shouldRetryAnalytics,
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export type { CostTrendPoint, PerformancePoint, TopCostEntry };
