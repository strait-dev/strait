import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import type { ChartConfig } from "@setluca/ui/components/chart";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { AreaChart, BarChart, LineChart } from "@setluca/ui/components/charts";
import { Shell } from "@setluca/ui/components/shell";
import { type UseQueryResult, useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import type { ReactNode } from "react";
import { z } from "zod";
import AnalyticsNotice from "@/components/common/analytics-notice";
import ErrorComponent from "@/components/common/error-component";
import InlineError from "@/components/common/inline-error";
import { PageHeading } from "@/components/common/page-heading";
import { PeriodPicker } from "@/components/common/period-picker";
import {
  costTrendsQueryOptions,
  performanceQueryOptions,
  topCostsQueryOptions,
} from "@/hooks/api/use-analytics";
import {
  analyticsProblem,
  isAnalyticsNotConfigured,
} from "@/lib/analytics-problem";
import { BAR_SIZE, shortLabel } from "@/lib/charts";
import { seo } from "@/lib/seo";

type AnalyticsWindow = "7d" | "30d" | "90d";

const WINDOWS: { value: AnalyticsWindow; label: string }[] = [
  { value: "7d", label: "7 days" },
  { value: "30d", label: "30 days" },
  { value: "90d", label: "90 days" },
];

const COST_TRENDS_CONFIG = {
  amount_cents: { label: "Cost", color: "chart-1" },
} satisfies ChartConfig;

const TOP_COSTS_CONFIG = {
  amount_cents: { label: "Cost", color: "chart-1" },
} satisfies ChartConfig;

const RUN_VOLUME_CONFIG = {
  run_count: { label: "Runs", color: "chart-1" },
} satisfies ChartConfig;

const SUCCESS_RATE_CONFIG = {
  success_rate: { label: "Success rate", color: "chart-positive" },
} satisfies ChartConfig;

const formatDollars = (value: number) => `$${(value / 100).toFixed(2)}`;
/** The API counts cents. A whole dollar needs no decimals. */
const formatDollarsAxis = (value: number) =>
  `$${(value / 100).toFixed(value % 100 === 0 ? 0 : 2)}`;

/** The day of a point on a time axis. The API counts days in UTC. */
const formatDay = (value: string) =>
  new Date(value).toLocaleDateString("en-US", {
    day: "numeric",
    month: "short",
    timeZone: "UTC",
  });

const formatPercent = (value: number) => `${value.toFixed(1)}%`;

const analyticsSearchSchema = z.object({
  window: z.enum(["7d", "30d", "90d"]).optional().catch(undefined),
});

export const Route = createFileRoute("/app/analytics")({
  validateSearch: zodValidator(analyticsSearchSchema),
  loaderDeps: ({ search }) => ({ window: search.window ?? "30d" }),
  loader: async ({ context, deps }) => {
    await Promise.allSettled([
      context.queryClient.ensureQueryData(costTrendsQueryOptions(deps.window)),
      context.queryClient.ensureQueryData(topCostsQueryOptions(deps.window)),
      context.queryClient.ensureQueryData(performanceQueryOptions(deps.window)),
    ]);
  },
  head: () => ({ meta: seo({ title: "Analytics" }) }),
  errorComponent: ErrorComponent,
  component: AnalyticsPage,
});

/** A chart with no answer says why, so it is never mistaken for a chart with no data. */
function ChartAnswer({
  query,
  children,
}: {
  query: UseQueryResult<unknown>;
  children: ReactNode;
}) {
  if (query.isError) {
    const { title, message } = analyticsProblem(query.error);
    return (
      <InlineError
        message={`${title}. ${message}`}
        onRetry={() => query.refetch()}
      />
    );
  }
  if (query.isPending) {
    return <ChartEmptyState message="Loading." />;
  }
  return children;
}

function AnalyticsPage() {
  const navigate = Route.useNavigate();
  const search = Route.useSearch();
  const selectedWindow = search.window ?? "30d";

  const costTrends = useQuery(costTrendsQueryOptions(selectedWindow));
  const topCosts = useQuery(topCostsQueryOptions(selectedWindow));
  const performance = useQuery(performanceQueryOptions(selectedWindow));

  const costData = costTrends.data ?? [];
  const topCostData = topCosts.data ?? [];
  const perfData = performance.data ?? [];
  const notConfigured = [costTrends, topCosts, performance].find((query) =>
    isAnalyticsNotConfigured(query.error)
  );

  return (
    <Shell>
      <PageHeading
        actions={
          <PeriodPicker
            onChange={(window) =>
              navigate({
                search: (prev) => ({
                  ...prev,
                  window: window === "30d" ? undefined : window,
                }),
              })
            }
            options={WINDOWS}
            value={selectedWindow}
          />
        }
        description="Cost, success rate and number of runs over time."
        title="Analytics"
      />

      {notConfigured ? (
        <AnalyticsNotice
          error={notConfigured.error}
          onRetry={() => notConfigured.refetch()}
        />
      ) : (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          {/* Cost trends */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle>Cost trends</CardTitle>
            </CardHeader>
            <CardContent>
              <ChartAnswer query={costTrends}>
                {costData.length > 0 ? (
                  <div className="h-[240px]">
                    <AreaChart
                      config={COST_TRENDS_CONFIG}
                      containerHeight={240}
                      data={costData}
                      dataKey="date"
                      legend={false}
                      valueFormatter={formatDollars}
                      xAxisProps={{ tickFormatter: formatDay }}
                      yAxisProps={{
                        allowDecimals: false,
                        domain: [0, "auto"],
                        tickFormatter: formatDollarsAxis,
                      }}
                    />
                  </div>
                ) : (
                  <ChartEmptyState message="No cost data available for this time window." />
                )}
              </ChartAnswer>
            </CardContent>
          </Card>

          {/* Top cost contributors */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle>Top cost contributors</CardTitle>
            </CardHeader>
            <CardContent>
              <ChartAnswer query={topCosts}>
                {topCostData.length > 0 ? (
                  <div className="h-[240px]">
                    <BarChart
                      barSize={BAR_SIZE}
                      config={TOP_COSTS_CONFIG}
                      containerHeight={240}
                      data={topCostData}
                      dataKey="name"
                      layout="vertical"
                      legend={false}
                      valueFormatter={formatDollars}
                      xAxisProps={{
                        allowDecimals: false,
                        tickFormatter: formatDollarsAxis,
                      }}
                      yAxisProps={{ tickFormatter: shortLabel, width: 160 }}
                    />
                  </div>
                ) : (
                  <ChartEmptyState message="No project cost data available for this time window." />
                )}
              </ChartAnswer>
            </CardContent>
          </Card>

          {/* Run volume */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle>Run volume</CardTitle>
            </CardHeader>
            <CardContent>
              <ChartAnswer query={costTrends}>
                {costData.length > 0 ? (
                  <div className="h-[240px]">
                    <BarChart
                      barSize={BAR_SIZE}
                      config={RUN_VOLUME_CONFIG}
                      containerHeight={240}
                      data={costData}
                      dataKey="date"
                      legend={false}
                      xAxisProps={{ tickFormatter: formatDay }}
                      yAxisProps={{ allowDecimals: false, domain: [0, "auto"] }}
                    />
                  </div>
                ) : (
                  <ChartEmptyState message="No run volume data available for this time window." />
                )}
              </ChartAnswer>
            </CardContent>
          </Card>

          {/* Performance */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle>Success rate</CardTitle>
            </CardHeader>
            <CardContent>
              <ChartAnswer query={performance}>
                {perfData.length > 0 ? (
                  <div className="h-[240px]">
                    <LineChart
                      config={SUCCESS_RATE_CONFIG}
                      containerHeight={240}
                      data={perfData}
                      dataKey="date"
                      legend={false}
                      valueFormatter={formatPercent}
                      yAxisProps={{
                        domain: [0, 100],
                        tickFormatter: (value: number) => `${value}%`,
                      }}
                    />
                  </div>
                ) : (
                  <ChartEmptyState message="No performance data available for this time window." />
                )}
              </ChartAnswer>
            </CardContent>
          </Card>
        </div>
      )}
    </Shell>
  );
}
