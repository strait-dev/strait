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
import { costsQueryOptions } from "@/hooks/api/use-analytics";
import { formatBucket, formatBucketTick, type Period } from "@/lib/charts";
import { formatMicroUsd } from "@/lib/format";

const HEIGHT = 200;
/** The last digit that a cost shows, 0.0001 dollars. */
const SMALLEST_SHOWN_MICROUSD = 100;
const COLOR = "var(--chart-3)";

/** What the runs cost, and which jobs cost the most. */
export function CostCards({ period }: { period: Period }) {
  const query = useQuery(costsQueryOptions(period));
  const targetOf = useAnalyticsTargets();
  const spent = query.data?.buckets.reduce((sum, { spend }) => sum + spend, 0);
  const empty = <ChartEmptyState message="No run had a cost in this period." />;
  return (
    <>
      <ChartCard
        description={spent ? `${formatMicroUsd(spent)} in total.` : undefined}
        height={HEIGHT}
        query={query}
        title="Run cost over time"
      >
        {({ bucket, buckets }) =>
          spent ? (
            <>
              <ColumnChart
                data={buckets}
                dataKey="period"
                formatTick={(start) => formatBucketTick(start, bucket)}
                formatValue={formatMicroUsd}
                height={HEIGHT}
                renderTooltip={(row) => (
                  <ChartTooltip
                    rows={[
                      {
                        color: COLOR,
                        label: "Run cost",
                        value: formatMicroUsd(row.spend),
                      },
                    ]}
                    title={formatBucket(row.period, bucket)}
                  />
                )}
                series={[{ color: COLOR, key: "spend", label: "Run cost" }]}
              />
              <ul className="sr-only">
                {buckets.map((row) => (
                  <li key={row.period} suppressHydrationWarning>
                    {formatBucket(row.period, bucket)}:{" "}
                    {formatMicroUsd(row.spend)}
                  </li>
                ))}
              </ul>
            </>
          ) : (
            empty
          )
        }
      </ChartCard>
      <ChartCard height={HEIGHT} query={query} title="Most expensive jobs">
        {(costs) => {
          // A cost too small to print would read as a job that is free.
          const jobs = costs.jobs.filter(
            ({ cost_microusd }) => cost_microusd >= SMALLEST_SHOWN_MICROUSD
          );
          return jobs.length > 0 ? (
            <RankedList
              label="Cost of each job"
              rows={jobs.map((job) => ({
                key: job.id,
                label: (
                  <TargetPageLink
                    target={targetOf({ job_id: job.id, slug: job.name })}
                  />
                ),
                note: `${job.run_count.toLocaleString()} runs`,
                share: job.cost_microusd / jobs[0].cost_microusd,
                value: formatMicroUsd(job.cost_microusd),
              }))}
            />
          ) : (
            empty
          );
        }}
      </ChartCard>
    </>
  );
}
