import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { useQuery } from "@tanstack/react-query";
import {
  TargetPageLink,
  useAnalyticsTargets,
} from "@/components/charts/analytics-target";
import { ChartCard } from "@/components/charts/chart-card";
import { ChartTooltip } from "@/components/charts/chart-tooltip";
import { ColumnChart } from "@/components/charts/column-chart";
import { RankedList } from "@/components/charts/ranked-list";
import {
  durationsQueryOptions,
  runsOverviewQueryOptions,
  slowestJobsQueryOptions,
} from "@/hooks/api/use-analytics";
import { durationColumns, formatRate, type Period } from "@/lib/charts";
import { formatMillis } from "@/lib/format";

const HEIGHT = 200;
const COLOR = "var(--chart-3)";

/** How long runs take, and which jobs take the longest. */
export function DurationCards({ period }: { period: Period }) {
  const distribution = useQuery(durationsQueryOptions(period));
  const { data: overview } = useQuery(runsOverviewQueryOptions(period));
  const slowest = useQuery(slowestJobsQueryOptions(period));
  const targetOf = useAnalyticsTargets();
  const durations = overview?.durations;

  return (
    <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
      <ChartCard
        description={
          durations
            ? `Average ${formatMillis(durations.avg)}, p95 ${formatMillis(durations.p95)}, p99 ${formatMillis(durations.p99)}`
            : "Finished runs by how long they took."
        }
        height={HEIGHT}
        query={distribution}
        title="How long runs take"
      >
        {(rows) => {
          const columns = durationColumns(rows);
          const total = rows.reduce((sum, { count }) => sum + count, 0);
          return total > 0 ? (
            <>
              <ColumnChart
                data={columns}
                dataKey="label"
                height={HEIGHT}
                renderTooltip={(row) => (
                  <ChartTooltip
                    note={`${formatRate((row.count / total) * 100)} of all runs`}
                    rows={[
                      {
                        color: COLOR,
                        label: "runs",
                        value: row.count.toLocaleString(),
                      },
                    ]}
                    title={row.label}
                  />
                )}
                series={[{ color: COLOR, key: "count", label: "Runs" }]}
              />
              <ul className="sr-only">
                {columns.map(({ count, label }) => (
                  <li key={label}>
                    {label}: {count} runs
                  </li>
                ))}
              </ul>
            </>
          ) : (
            <ChartEmptyState message="No run finished in this period." />
          );
        }}
      </ChartCard>

      <ChartCard
        description="By p95 duration, among the 10 slowest on average. Jobs with fewer than 5 runs are left out."
        height={HEIGHT}
        query={slowest}
        title="Slowest jobs"
      >
        {(rows) => {
          if (rows === null) {
            return (
              <ChartEmptyState message="This list covers 30 days at most. Choose a shorter period." />
            );
          }
          return rows.length > 0 ? (
            <RankedList
              label="p95 duration of each job"
              rows={rows.map((job) => ({
                key: job.job_id,
                label: (
                  <TargetPageLink
                    target={targetOf({
                      job_id: job.job_id,
                      slug: job.job_slug,
                    })}
                  />
                ),
                note: `average ${formatMillis(job.avg_duration_secs * 1000)}`,
                share: job.p95_duration_secs / rows[0].p95_duration_secs,
                value: formatMillis(job.p95_duration_secs * 1000),
              }))}
            />
          ) : (
            <ChartEmptyState message="No job has 5 runs in this period yet." />
          );
        }}
      </ChartCard>
    </div>
  );
}
