import { Card, CardContent } from "@setluca/ui/components/card";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { cn } from "@setluca/ui/utils";
import { useQuery } from "@tanstack/react-query";
import { dimmedWhile } from "@/components/charts/entrance";
import { Headline } from "@/components/charts/headline";
import { RunsLegend, RunsOverTime } from "@/components/charts/runs-over-time";
import { Sparkline } from "@/components/charts/sparkline";
import AnalyticsNotice from "@/components/common/analytics-notice";
import {
  type RunsOverview,
  runsOverviewQueryOptions,
} from "@/hooks/api/use-analytics";
import {
  changeSince,
  formatKnownMillis,
  formatRate,
  PERIODS,
  type Period,
  runTotals,
  successRate,
} from "@/lib/charts";
import { formatMillis } from "@/lib/format";
import { ActivityIcon } from "@/lib/icons";

const CHART_HEIGHT = 240;

/** How the runs of a period went: four numbers against the period before, over the runs of each hour or day. */
export function RunsOverviewCard({ period }: { period: Period }) {
  const { data, error, isPlaceholderData, refetch } = useQuery(
    runsOverviewQueryOptions(period)
  );
  if (data) {
    return (
      <Card aria-busy={isPlaceholderData}>
        <CardContent
          className={cn("grid gap-6", dimmedWhile(isPlaceholderData))}
        >
          <Overview overview={data} />
        </CardContent>
      </Card>
    );
  }
  if (error) {
    return <AnalyticsNotice error={error} onRetry={() => refetch()} />;
  }
  return (
    <Card aria-busy="true">
      <CardContent className="grid gap-6">
        <span className="sr-only" role="status">
          Loading runs
        </span>
        <Skeleton aria-hidden="true" className="h-60 w-full sm:h-32" />
        <Skeleton
          aria-hidden="true"
          className="w-full"
          style={{ height: CHART_HEIGHT + 40 }}
        />
      </CardContent>
    </Card>
  );
}

function Overview({ overview }: { overview: RunsOverview }) {
  const { bucket, buckets, durations, previousDurations } = overview;
  const { label } = PERIODS[overview.period];
  const totals = runTotals(buckets);
  const before = runTotals(overview.previous);
  const rate = successRate(totals);
  // Without a run before there is nothing to compare with, and 0 would claim there was.
  const compare = before.total > 0;
  const shared = {
    comparedTo: `vs prior ${overview.period}`,
    noChange: totals.total > 0 ? `No runs in the ${label} before` : "",
  };

  return (
    <>
      <dl className="grid grid-cols-2 gap-x-6 gap-y-6 lg:grid-cols-[1.4fr_1fr_1fr_1fr] lg:gap-x-0 lg:divide-x lg:[&>div:not(:first-child)]:ps-6 lg:[&>div:not(:last-child)]:pe-6">
        <Headline
          {...shared}
          change={changeSince(rate, successRate(before), "points")}
          className="col-span-2 lg:col-span-1"
          good="up"
          label="Success rate"
          lead
          trend={
            totals.total > 0 ? (
              <Sparkline values={buckets.map(successRate)} />
            ) : null
          }
          value={rate === null ? "No runs" : formatRate(rate)}
        />
        <Headline
          {...shared}
          change={
            compare ? changeSince(totals.failed, before.failed, "count") : null
          }
          good="down"
          label="Failed runs"
          trend={
            totals.total > 0 ? (
              <Sparkline values={buckets.map(({ failed }) => failed)} />
            ) : null
          }
          value={totals.failed.toLocaleString()}
        />
        <Headline
          {...shared}
          change={changeSince(totals.total, before.total, "percent")}
          good="either"
          label="Finished runs"
          trend={
            totals.total > 0 ? (
              <Sparkline values={buckets.map(({ total }) => total)} />
            ) : null
          }
          value={totals.total.toLocaleString()}
        />
        <Headline
          {...shared}
          change={changeSince(
            durations?.p95 ?? null,
            previousDurations?.p95 ?? null,
            "percent"
          )}
          className="col-span-2 sm:col-span-1"
          good="down"
          label="p95 duration"
          trend={
            durations ? (
              <p className="flex h-6 items-end text-muted-foreground text-xs tabular-nums">
                Average {formatMillis(durations.avg)}
              </p>
            ) : null
          }
          value={formatKnownMillis(durations?.p95 ?? null)}
        />
      </dl>

      <section aria-label="Runs over time" className="grid gap-4">
        <div className="flex flex-wrap items-center justify-between gap-x-6 gap-y-2">
          <RunsLegend totals={totals} />
          <p className="text-muted-foreground text-xs">
            {bucket === "hour"
              ? "By the hour a run was created, in your time zone"
              : "By the day a run was created, in UTC"}
          </p>
        </div>
        {totals.total > 0 ? (
          <RunsOverTime
            bucket={bucket}
            buckets={buckets}
            height={CHART_HEIGHT}
          />
        ) : (
          <div
            className="flex items-center justify-center"
            style={{ height: CHART_HEIGHT }}
          >
            <ChartEmptyState
              icon={ActivityIcon}
              message={`No run finished in the last ${label}. Trigger a job to see it here.`}
            />
          </div>
        )}
      </section>
    </>
  );
}
