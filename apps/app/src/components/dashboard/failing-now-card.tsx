import {
  Card,
  CardAction,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import {
  TargetRunsLink,
  useAnalyticsTargets,
} from "@/components/charts/analytics-target";
import { RankedList } from "@/components/charts/ranked-list";
import { RelativeTime } from "@/components/common/relative-time";
import { useRunTargetNames } from "@/components/dashboard/use-run-target-names";
import type {
  PaginatedResponse,
  RunStatus,
  RunSummary,
} from "@/hooks/api/types";
import { failingJobsQueryOptions } from "@/hooks/api/use-analytics";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { formatRate } from "@/lib/charts";
import { statusColor } from "@/lib/status-color";

const FAILED_STATUSES: RunStatus[] = ["failed", "dead_letter", "timed_out"];
const SHOWN_JOBS = 4;

export const latestFailuresQueryOptions = () =>
  runsQueryOptions({ limit: 4, statuses: FAILED_STATUSES });

/** Where the failures are: the jobs with the most of them, then the newest failed runs. */
export default function FailingNowCard() {
  const { data } = useQuery(latestFailuresQueryOptions());
  const latest = data as PaginatedResponse<RunSummary> | undefined;

  return (
    <Card className="min-w-0">
      <CardHeader>
        <CardTitle level={2}>What is failing</CardTitle>
        {latest?.data.length ? (
          <CardAction>
            <Link
              className="rounded-sm text-muted-foreground text-sm hover:text-foreground hover:underline"
              search={{ status: FAILED_STATUSES, nested: true }}
              to="/app/runs"
            >
              All failed runs
            </Link>
          </CardAction>
        ) : null}
      </CardHeader>
      <CardContent className="grid gap-6">
        <FailingJobs isAlone={latest?.data.length === 0} />
        <LatestFailures />
      </CardContent>
    </Card>
  );
}

/** Left out without an answer: the overview says why analytics have none. */
function FailingJobs({
  isAlone,
}: {
  /** No run ever failed, which the list below says. */
  isAlone: boolean;
}) {
  const { data, isPending } = useQuery(failingJobsQueryOptions("24h"));
  const targetOf = useAnalyticsTargets();
  if (isPending) {
    return <Skeleton aria-hidden="true" className="h-32 w-full" />;
  }
  if (!data) {
    return null;
  }
  if (data.length === 0) {
    return isAlone ? null : (
      <p className="text-muted-foreground text-sm">
        No job failed in the last 24 hours.
      </p>
    );
  }
  return (
    <RankedList
      label="Jobs with the most failed runs in the last 24 hours"
      rows={data.slice(0, SHOWN_JOBS).map((job) => ({
        color: statusColor("failed"),
        key: job.job_id,
        label: (
          <TargetRunsLink statuses={FAILED_STATUSES} target={targetOf(job)} />
        ),
        note: `${formatRate(job.failure_rate * 100)} of ${job.total.toLocaleString()} runs`,
        share: job.failure_rate,
        value: `${job.failed_count.toLocaleString()} failed`,
      }))}
    />
  );
}

function LatestFailures() {
  const { data, isError, isPending } = useQuery(latestFailuresQueryOptions());
  const nameOf = useRunTargetNames();
  if (isPending) {
    return <Skeleton aria-hidden="true" className="h-40 w-full" />;
  }
  if (isError) {
    return (
      <p className="text-muted-foreground text-sm">
        The latest failures could not be loaded.
      </p>
    );
  }
  const runs = (data as PaginatedResponse<RunSummary>).data;
  if (runs.length === 0) {
    return <p className="text-muted-foreground text-sm">No run has failed.</p>;
  }
  return (
    <section aria-labelledby="latest-failures">
      <h3 className="mb-1 text-muted-foreground text-xs" id="latest-failures">
        Latest failures
      </h3>
      <ul className="-mx-2">
        {runs.map((run) => (
          <li key={run.id}>
            <Link
              className="grid gap-0.5 rounded-md px-2 py-2 transition-colors duration-(--duration-instant) hover:bg-muted"
              params={{ id: run.id }}
              to="/app/runs/$id"
            >
              <span className="flex items-baseline justify-between gap-4 text-sm">
                <span className="min-w-0 truncate font-medium">
                  {nameOf(run.target)}
                </span>
                <span className="shrink-0 text-muted-foreground text-xs">
                  <RelativeTime focusable={false} value={run.created_at} />
                </span>
              </span>
              <span
                className="truncate text-muted-foreground text-xs"
                title={run.error}
              >
                {run.error ||
                  (run.status === "timed_out"
                    ? "The run timed out"
                    : "The run has no error message")}
              </span>
            </Link>
          </li>
        ))}
      </ul>
    </section>
  );
}
