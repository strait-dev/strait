import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import {
  TargetRunsLink,
  useAnalyticsTargets,
} from "@/components/charts/analytics-target";
import { ChartCard } from "@/components/charts/chart-card";
import { RankedList } from "@/components/charts/ranked-list";
import { SuccessRateChart } from "@/components/charts/success-rate-chart";
import {
  failureReasonsQueryOptions,
  jobReliabilityQueryOptions,
  runsOverviewQueryOptions,
} from "@/hooks/api/use-analytics";
import { formatRate, type Period } from "@/lib/charts";
import { statusColor } from "@/lib/status-color";

const HEIGHT = 220;
const LIST_HEIGHT = 200;

/** The classes of error that the API sorts messages into. */
const REASON_LABELS = new Map([
  ["timeout", "Timeout"],
  ["canceled", "Canceled"],
  ["rate_limited", "Rate limited"],
  ["network_error", "Network error"],
  ["http_client_error", "HTTP 4xx answer"],
  ["http_server_error", "HTTP 5xx answer"],
  ["panic", "Panic"],
  ["validation_error", "Validation error"],
  ["application_error", "Error in the code"],
  ["unknown_error", "Error without a message"],
]);

/** Whether runs get more reliable, which jobs do not, and with what errors. */
export function ReliabilityCards({ period }: { period: Period }) {
  const overview = useQuery(runsOverviewQueryOptions(period));
  const jobs = useQuery(jobReliabilityQueryOptions(period));
  const reasons = useQuery(failureReasonsQueryOptions(period));
  const targetOf = useAnalyticsTargets();

  return (
    <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
      <ChartCard
        className="lg:col-span-2"
        description="The share of finished runs that completed."
        height={HEIGHT}
        query={overview}
        title="Success rate over time"
      >
        {({ bucket, buckets }) =>
          buckets.some(({ total }) => total > 0) ? (
            <SuccessRateChart
              bucket={bucket}
              buckets={buckets}
              height={HEIGHT}
            />
          ) : (
            <ChartEmptyState message="No run finished in this period." />
          )
        }
      </ChartCard>

      <ChartCard
        description="Lowest success rate first. Jobs with fewer than 5 runs are left out."
        height={LIST_HEIGHT}
        query={jobs}
        title="Least reliable jobs"
      >
        {(rows) =>
          rows.length > 0 ? (
            <RankedList
              label="Success rate of each job, with a bar for the runs that failed"
              rows={rows.slice(0, 6).map((job) => ({
                color: statusColor("failed"),
                key: job.job_id,
                label: <TargetRunsLink target={targetOf(job)} />,
                note: `${job.failed.toLocaleString()} of ${job.total.toLocaleString()} runs failed`,
                share: job.failed / job.total,
                value: formatRate(job.success_rate * 100),
              }))}
            />
          ) : (
            <ChartEmptyState message="No job has 5 runs in this period yet." />
          )
        }
      </ChartCard>

      <ChartCard
        description="From the error events that your code sends with a run."
        height={LIST_HEIGHT}
        query={reasons}
        title="Most common errors"
      >
        {(rows) =>
          rows.length > 0 ? (
            <RankedList
              label="Errors by number of events"
              rows={rows.map((reason) => ({
                color: statusColor("failed"),
                key: reason.message,
                label: REASON_LABELS.get(reason.message) ?? reason.message,
                note: (
                  <Link
                    className="rounded-sm hover:text-foreground hover:underline"
                    params={{ id: reason.example_run_id }}
                    to="/app/runs/$id"
                  >
                    Latest run
                    <span className="sr-only">
                      {" "}
                      with {REASON_LABELS.get(reason.message) ?? reason.message}
                    </span>
                  </Link>
                ),
                share: reason.count / rows[0].count,
                value: reason.count.toLocaleString(),
              }))}
            />
          ) : (
            <ChartEmptyState message="No run sent an error event in this period." />
          )
        }
      </ChartCard>
    </div>
  );
}
