import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { zodValidator } from "@tanstack/zod-adapter";
import type { ReactNode } from "react";
import { z } from "zod";
import { CostCards } from "@/components/charts/cost-cards";
import { DurationCards } from "@/components/charts/duration-cards";
import { ReliabilityCards } from "@/components/charts/reliability-cards";
import { RunsOverviewCard } from "@/components/charts/runs-overview";
import { TriggersCard } from "@/components/charts/triggers-card";
import AnalyticsNotice from "@/components/common/analytics-notice";
import ErrorComponent from "@/components/common/error-component";
import { PageHeading } from "@/components/common/page-heading";
import { PeriodPicker } from "@/components/common/period-picker";
import {
  costsQueryOptions,
  durationsQueryOptions,
  failureReasonsQueryOptions,
  jobReliabilityQueryOptions,
  runsByTriggerQueryOptions,
  runsOverviewQueryOptions,
  slowestJobsQueryOptions,
} from "@/hooks/api/use-analytics";
import { PERIOD_KEYS, PERIODS, type Period } from "@/lib/charts";
import { seo } from "@/lib/seo";

const DEFAULT_PERIOD: Period = "30d";
const PERIOD_OPTIONS = PERIOD_KEYS.map((value) => ({
  value,
  label: PERIODS[value].label,
}));

const analyticsSearchSchema = z.object({
  window: z
    .enum(PERIOD_KEYS as [Period, ...Period[]])
    .optional()
    .catch(undefined),
});

export const Route = createFileRoute("/app/analytics")({
  validateSearch: zodValidator(analyticsSearchSchema),
  loaderDeps: ({ search }) => ({ period: search.window ?? DEFAULT_PERIOD }),
  loader: async ({ cause, context: { queryClient }, deps: { period } }) => {
    const answers = Promise.allSettled([
      queryClient.ensureQueryData(runsOverviewQueryOptions(period)),
      queryClient.ensureQueryData(jobReliabilityQueryOptions(period)),
      queryClient.ensureQueryData(failureReasonsQueryOptions(period)),
      queryClient.ensureQueryData(durationsQueryOptions(period)),
      queryClient.ensureQueryData(slowestJobsQueryOptions(period)),
      queryClient.ensureQueryData(runsByTriggerQueryOptions(period)),
      queryClient.ensureQueryData(costsQueryOptions(period)),
    ]);
    // On a change of period the page moves at once and dims the old numbers.
    if (cause !== "stay") {
      await answers;
    }
  },
  head: () => ({ meta: seo({ title: "Analytics" }) }),
  errorComponent: ErrorComponent,
  component: AnalyticsPage,
});

function Section({ children, title }: { children: ReactNode; title: string }) {
  return (
    <section aria-label={title} className="grid gap-3">
      <h2 className="text-title">{title}</h2>
      {children}
    </section>
  );
}

function AnalyticsPage() {
  const navigate = Route.useNavigate();
  const period = Route.useSearch().window ?? DEFAULT_PERIOD;
  const overview = useQuery(runsOverviewQueryOptions(period));
  // Without a run every chart below would be empty, which the overview says once.
  const hasRuns = overview.data?.buckets.some(({ total }) => total > 0) ?? true;

  return (
    <Shell>
      <PageHeading
        actions={
          <PeriodPicker
            onChange={(next) =>
              navigate({
                replace: true,
                resetScroll: false,
                search: (prev) => ({
                  ...prev,
                  window: next === DEFAULT_PERIOD ? undefined : next,
                }),
              })
            }
            options={PERIOD_OPTIONS}
            value={period}
          />
        }
        description="How reliable, how fast and how expensive the runs of this project are."
        title="Analytics"
      />

      {/* What stops this read stops them all, and one notice says it. */}
      {overview.isError && !overview.data ? (
        <AnalyticsNotice
          error={overview.error}
          onRetry={() => overview.refetch()}
        />
      ) : (
        <div className="grid gap-8">
          <RunsOverviewCard period={period} />
          {hasRuns ? (
            <>
              <Section title="Reliability">
                <ReliabilityCards period={period} />
              </Section>
              <Section title="Speed">
                <DurationCards period={period} />
              </Section>
              <Section title="Volume and cost">
                <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
                  <TriggersCard period={period} />
                  <CostCards period={period} />
                </div>
              </Section>
            </>
          ) : null}
        </div>
      )}
    </Shell>
  );
}
