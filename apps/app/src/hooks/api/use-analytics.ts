import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { DEFAULT_GC_TIME } from "@/hooks/utils";
import {
  isAnalyticsNotConfigured,
  shouldRetryAnalytics,
} from "@/lib/analytics-problem";
import {
  fillBuckets,
  PERIODS,
  type Period,
  periodRanges,
  runBucket,
} from "@/lib/charts";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

type PeriodInput = { period: Period };

/** Live updates read analytics again once a minute at most. */
const ANALYTICS_STALE_TIME = 60_000;
/** The most jobs or reasons that one list shows. */
const LIST_LIMIT = 6;
const TABLE_LIMIT = 10;
/** The API reads the slowest jobs of 30 days at most. */
const SLOWEST_JOBS_HOURS: Partial<Record<Period, number>> = {
  "24h": 24,
  "7d": 7 * 24,
  "30d": 30 * 24,
};

type SummaryAnswer = {
  avg_duration_ms: number;
  p95_duration_ms: number;
  p99_duration_ms: number;
  total: number;
};

/** The API answers 0 for the duration of no runs, which is not a duration. */
const durationsOf = (summary: SummaryAnswer) =>
  summary.total > 0
    ? {
        avg: summary.avg_duration_ms,
        p95: summary.p95_duration_ms,
        p99: summary.p99_duration_ms,
      }
    : null;

const fetchRunsOverview = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data: { period } }) => {
    await requireActiveProjectAccess(context);
    const { bucket } = PERIODS[period];
    const { current, previous } = periodRanges(period, Date.now());
    const timeline = (range: typeof current) =>
      runWithSentryReport(
        apiEffect("GET", "/v2/analytics/runs-over-time", {
          query: { ...range, bucket },
        }),
        isAnalyticsNotConfigured
      );
    const summary = (range: typeof current) =>
      runWithSentryReport(
        apiEffect("GET", "/v2/analytics/run-summary", { query: range }),
        isAnalyticsNotConfigured
      );
    const [runs, runsBefore, durations, durationsBefore] = await Promise.all([
      timeline(current),
      timeline(previous),
      summary(current),
      summary(previous),
    ]);
    const nothing = { completed: 0, failed: 0, timed_out: 0, total: 0 };
    return {
      period,
      bucket,
      buckets: fillBuckets(runs.data ?? [], current, bucket, nothing).map(
        runBucket
      ),
      previous: (runsBefore.data ?? []).map(runBucket),
      durations: durationsOf(durations),
      previousDurations: durationsOf(durationsBefore),
    };
  });

const fetchFailingJobs = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const { current } = periodRanges(data.period, Date.now());
    const answer = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/top-failing-jobs", {
        query: { ...current, limit: LIST_LIMIT },
      }),
      isAnalyticsNotConfigured
    );
    return answer.data ?? [];
  });

const fetchFailureReasons = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const { current } = periodRanges(data.period, Date.now());
    const answer = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/run-failure-reasons", {
        query: { ...current, limit: LIST_LIMIT },
      }),
      isAnalyticsNotConfigured
    );
    return answer.data ?? [];
  });

const fetchJobReliability = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const { current } = periodRanges(data.period, Date.now());
    const answer = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/job-reliability", {
        query: { ...current, limit: TABLE_LIMIT },
      }),
      isAnalyticsNotConfigured
    );
    return answer.data ?? [];
  });

const fetchDurations = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const { current } = periodRanges(data.period, Date.now());
    const answer = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/run-duration-distribution", {
        query: current,
      }),
      isAnalyticsNotConfigured
    );
    return (answer.data ?? []).map(({ count, range }) => ({ count, range }));
  });

const fetchSlowestJobs = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const hours = SLOWEST_JOBS_HOURS[data.period];
    if (hours === undefined) {
      return null;
    }
    const answer = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/performance", {
        query: { period_hours: hours },
      }),
      isAnalyticsNotConfigured
    );
    return [...(answer.slowest_jobs ?? [])]
      .sort((a, b) => b.p95_duration_secs - a.p95_duration_secs)
      .slice(0, LIST_LIMIT);
  });

const fetchRunsByTrigger = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const { current } = periodRanges(data.period, Date.now());
    const answer = await runWithSentryReport(
      apiEffect("GET", "/v2/analytics/runs-by-trigger", { query: current }),
      isAnalyticsNotConfigured
    );
    return answer.data ?? [];
  });

const fetchCosts = createServerFn({ method: "GET" })
  .validator((data: PeriodInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data: { period } }) => {
    await requireActiveProjectAccess(context);
    const { bucket } = PERIODS[period];
    const { current } = periodRanges(period, Date.now());
    const [trends, top] = await Promise.all([
      runWithSentryReport(
        apiEffect("GET", "/v2/analytics/cost-trends", { query: current }),
        isAnalyticsNotConfigured
      ),
      runWithSentryReport(
        apiEffect("GET", "/v2/analytics/top-costs", {
          query: { ...current, limit: LIST_LIMIT },
        }),
        isAnalyticsNotConfigured
      ),
    ]);
    const spend = (trends.data ?? []).map((point) => ({
      period: point.period,
      spend: point.spend_microusd,
    }));
    return {
      bucket,
      buckets: fillBuckets(spend, current, bucket, { spend: 0 }),
      jobs: (top.data ?? []).filter((job) => job.cost_microusd > 0),
    };
  });

/** What every analytics query shares. The old numbers stay on the page until those of the new period are in. */
const SHARED = {
  retry: shouldRetryAnalytics,
  staleTime: ANALYTICS_STALE_TIME,
  gcTime: DEFAULT_GC_TIME,
  placeholderData: keepPreviousData,
} as const;

// Live updates read everything under "analytics" again.
export const runsOverviewQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "runs-overview", period],
    queryFn: () => fetchRunsOverview({ data: { period } }),
  });

export const failingJobsQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "failing-jobs", period],
    queryFn: () => fetchFailingJobs({ data: { period } }),
  });

export const failureReasonsQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "failure-reasons", period],
    queryFn: () => fetchFailureReasons({ data: { period } }),
  });

export const jobReliabilityQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "job-reliability", period],
    queryFn: () => fetchJobReliability({ data: { period } }),
  });

export const durationsQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "durations", period],
    queryFn: () => fetchDurations({ data: { period } }),
  });

/** Null for a period longer than the API reads. */
export const slowestJobsQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "slowest-jobs", period],
    queryFn: () => fetchSlowestJobs({ data: { period } }),
  });

export const runsByTriggerQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "runs-by-trigger", period],
    queryFn: () => fetchRunsByTrigger({ data: { period } }),
  });

export const costsQueryOptions = (period: Period) =>
  queryOptions({
    ...SHARED,
    queryKey: ["analytics", "costs", period],
    queryFn: () => fetchCosts({ data: { period } }),
  });

export type RunsOverview = Awaited<ReturnType<typeof fetchRunsOverview>>;
