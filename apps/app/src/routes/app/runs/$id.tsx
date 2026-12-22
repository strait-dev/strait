import { HugeiconsIcon } from "@hugeicons/react";
import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@setluca/ui/components/alert";
import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { CodeBlock } from "@setluca/ui/components/code-block";
import { CopyButton } from "@setluca/ui/components/copy-button";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import { ExecutionTraceBar } from "@setluca/ui/components/execution-trace-bar";
import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import {
  Timeline,
  TimelineDate,
  TimelineHeader,
  TimelineIndicator,
  TimelineItem,
  TimelineSeparator,
  TimelineTitle,
} from "@setluca/ui/components/timeline";
import {
  ToggleGroup,
  ToggleGroupItem,
} from "@setluca/ui/components/toggle-group";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { Fragment, useState } from "react";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { RunValue } from "@/components/dashboard/run-value";
import { ReplayRun } from "@/components/runs/replay-run";
import { RunKindBlock } from "@/components/runs/run-kind-block";
import { RunLink, RunTargetLink } from "@/components/runs/run-target";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  ExecutionTrace,
  PaginatedResponse,
  Run,
  RunEvent,
  RunStep,
} from "@/hooks/api/types";
import {
  runEventsQueryOptions,
  runQueryOptions,
  runStepsQueryOptions,
  useCancelRun,
} from "@/hooks/api/use-runs";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { formatDuration } from "@/lib/format";
import { AlertCircleIcon, XCircleIcon } from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { canReplayRun } from "@/lib/resource-permissions";
import { runEnded, runFailed } from "@/lib/run-status";
import { seo } from "@/lib/seo";
import { RUN_KIND_LABELS } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/runs/$id")({
  params: idParams("run"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound(
      "run",
      params.id,
      () => context.queryClient.ensureQueryData(runQueryOptions(params.id)),
      () => context.queryClient.prefetchQuery(runEventsQueryOptions(params.id))
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Run details" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/runs" entity="Run" />
    </Shell>
  ),
  component: RunDetailPage,
});

const LEVEL_FILTERS = ["all", "error", "warn", "info", "debug"] as const;
type LevelFilter = (typeof LEVEL_FILTERS)[number];

const EMPTY_ARRAY: never[] = [];

const DISPATCH_TRACE_SEGMENTS: {
  key: keyof ExecutionTrace;
  label: string;
  color: string;
}[] = [
  {
    key: "queue_wait_ms",
    label: "Queue wait",
    color: "var(--warning)",
  },
  { key: "dequeue_ms", label: "Dequeue", color: "var(--chart-5)" },
  { key: "dispatch_ms", label: "Dispatch", color: "var(--chart-4)" },
  { key: "connect_ms", label: "Connect", color: "var(--chart-3)" },
  { key: "ttfb_ms", label: "TTFB", color: "var(--brand)" },
  { key: "transfer_ms", label: "Transfer", color: "var(--chart-1)" },
];

function RunDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("run_detail_viewed", { run_id: id });
  const { data: run } = useSuspenseQuery(runQueryOptions(id)) as {
    data: Run | undefined;
  };
  const {
    data: eventsData,
    isError: eventsError,
    isLoading: eventsLoading,
  } = useQuery({
    ...runEventsQueryOptions(id),
    throwOnError: false,
  }) as {
    data: PaginatedResponse<RunEvent> | undefined;
    isError: boolean;
    isLoading: boolean;
  };
  const { data: stepsData } = useQuery({
    ...runStepsQueryOptions(id),
    enabled: !!run && run.kind !== "job",
    throwOnError: false,
  }) as { data: PaginatedResponse<RunStep> | undefined };
  const steps = stepsData?.data ?? EMPTY_ARRAY;
  const events = eventsData?.data ?? EMPTY_ARRAY;
  const [activeTab, setActiveTab] = useState("logs");
  const [cancelDialogOpen, setCancelDialogOpen] = useState(false);
  const isHydrated = useIsHydrated();
  const [levelFilter, setLevelFilter] = useState<LevelFilter>("all");
  const cancelRun = useCancelRun();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);

  const filteredEvents = (() => {
    if (levelFilter === "all") {
      return events;
    }
    return events.filter(
      (e) => (e.level ?? "info").toLowerCase() === levelFilter
    );
  })();

  const logText = filteredEvents
    .map(
      (e) =>
        `[${new Date(e.created_at).toISOString()}] [${(e.level ?? "info").toUpperCase()}] ${e.message}`
    )
    .join("\n");

  if (!run) {
    return (
      <Shell>
        <EntityNotFound backTo="/app/runs" entity="Run" />
      </Shell>
    );
  }

  const isFailed = runFailed(run.status);
  const hasEnded = runEnded(run.status);
  const canCancel = !hasEnded && permissions.canWriteRuns;

  return (
    <Shell>
      {/* Header */}
      <div className="flex flex-col gap-3 pt-4 pb-4 sm:flex-row sm:items-start sm:justify-between">
        <div className="flex flex-col gap-2 overflow-hidden">
          <div className="flex items-center gap-3">
            <h1 className="truncate text-balance font-mono text-h4">
              {run.id}
            </h1>
            <StatusBadge showDot status={run.status} />
          </div>
          <p className="text-pretty text-muted-foreground text-sm">
            {RUN_KIND_LABELS[run.kind]}: <RunTargetLink full run={run} />
            {run.target.version ? (
              <>
                <span className="mx-2 text-muted-foreground">·</span>v
                {run.target.version}
              </>
            ) : null}
            <span className="mx-2 text-muted-foreground">·</span>
            triggered by {run.triggered_by}
          </p>
        </div>
        <div className="flex shrink-0 gap-2">
          {hasEnded && canReplayRun(permissions, run) && (
            <ReplayRun run={run} steps={steps} />
          )}
          {canCancel && cancelDialogOpen && (
            <>
              <Button
                disabled={!isHydrated || cancelRun.isPending}
                onClick={() => setCancelDialogOpen(false)}
                variant="outline"
              >
                Keep running
              </Button>
              <Button
                disabled={!isHydrated || cancelRun.isPending}
                onClick={() =>
                  cancelRun.mutate(
                    { run_id: run.id },
                    {
                      onSettled: () => setCancelDialogOpen(false),
                    }
                  )
                }
                variant="destructive"
              >
                {cancelRun.isPending ? "Canceling..." : "Cancel run"}
              </Button>
            </>
          )}
          {canCancel && !cancelDialogOpen && (
            <Button
              disabled={!isHydrated || cancelRun.isPending}
              onClick={() => setCancelDialogOpen(true)}
              variant="outline"
            >
              <HugeiconsIcon className="mr-1.5" icon={XCircleIcon} size={14} />
              {cancelRun.isPending ? "Canceling..." : "Cancel"}
            </Button>
          )}
        </div>
      </div>

      {/* Dominant error banner */}
      {isFailed && run.error && (
        <Alert className="mb-6" variant="destructive">
          <HugeiconsIcon icon={AlertCircleIcon} size={20} />
          <AlertTitle className="text-base">
            {run.failure_reason ?? "Run failed"}
          </AlertTitle>
          <AlertDescription className="mt-1 font-mono text-sm">
            {run.error}
          </AlertDescription>
        </Alert>
      )}

      <RunKindBlock
        hasMoreSteps={stepsData?.has_more ?? false}
        run={run}
        steps={steps}
      />

      {/* Dispatch trace, above the fold */}
      {run.dispatch_trace && (
        <Card className="mb-6">
          <CardHeader>
            <CardTitle>Dispatch trace</CardTitle>
          </CardHeader>
          <CardContent>
            <ExecutionTraceBar
              formatValue={(value) => `${value}ms`}
              segments={DISPATCH_TRACE_SEGMENTS.map((segment) => ({
                label: segment.label,
                value: run.dispatch_trace?.[segment.key] ?? 0,
                color: segment.color,
              }))}
              total={run.dispatch_trace?.total_ms || 1}
            />
          </CardContent>
        </Card>
      )}

      {/* What happened: horizontal timeline */}
      <Card className="mb-6">
        <CardHeader>
          <CardTitle>What happened</CardTitle>
        </CardHeader>
        <CardContent>
          <RunTimeline run={run} />
        </CardContent>
      </Card>

      {/* Tabs */}
      <Tabs className="w-full" onValueChange={setActiveTab} value={activeTab}>
        <div className="flex flex-wrap items-center justify-between gap-3">
          <TabsList>
            <TabsTrigger value="logs">Logs ({events.length})</TabsTrigger>
            <TabsTrigger value="payload">Payload</TabsTrigger>
            <TabsTrigger value="response">Response</TabsTrigger>
          </TabsList>

          {activeTab === "logs" && events.length > 0 && (
            <div className="flex items-center gap-1">
              <ToggleGroup
                aria-label="Filter logs by level"
                emphasis="outline"
                onValueChange={(value) => {
                  const next = value[0];
                  if (next) {
                    setLevelFilter(next as LevelFilter);
                  }
                }}
                size="xs"
                value={[levelFilter]}
              >
                {LEVEL_FILTERS.map((lvl) => (
                  <ToggleGroupItem
                    aria-label={`Show ${lvl} logs`}
                    key={lvl}
                    value={lvl}
                  >
                    {lvl === "all" ? "All" : lvl}
                  </ToggleGroupItem>
                ))}
              </ToggleGroup>
              <CopyButton
                className="ml-2"
                size="sm"
                text={logText}
                variant="outline"
              >
                Copy
              </CopyButton>
            </div>
          )}
        </div>

        <TabsContent className="mt-6" value="logs">
          <LogViewer
            events={filteredEvents}
            isError={eventsError}
            isLoading={eventsLoading}
            logText={logText}
          />
        </TabsContent>

        <TabsContent className="mt-6" value="payload">
          <RunValue
            empty="No payload"
            maxHeight={500}
            name="payload"
            run={run}
          />
        </TabsContent>

        <TabsContent className="mt-6" value="response">
          <RunValue
            empty="No response data"
            maxHeight={500}
            name="result"
            run={run}
          />
        </TabsContent>
      </Tabs>
    </Shell>
  );
}

type TimelineStep = {
  label: string;
  at: string | null | undefined;
};

function formatTimelineTimestamp(value: string) {
  return `${new Date(value).toISOString().replace("T", " ").slice(0, 19)} UTC`;
}

function RunTimeline({ run }: { run: Run }) {
  const isHydrated = useIsHydrated();
  const steps: TimelineStep[] = [
    { label: "Created", at: run.created_at },
    ...(run.scheduled_at ? [{ label: "Scheduled", at: run.scheduled_at }] : []),
    { label: "Started", at: run.started_at },
    { label: "Finished", at: run.finished_at },
  ];
  const activeStep = steps.reduce(
    (last, step, index) => (step.at ? index + 1 : last),
    0
  );
  const duration =
    run.finished_at || isHydrated
      ? formatDuration(run.started_at ?? null, run.finished_at ?? null)
      : "In progress";

  return (
    <div className="flex flex-col gap-4">
      <Timeline
        orientation="horizontal"
        size="sm"
        value={activeStep}
        variant="primary"
      >
        {steps.map((step, index) => (
          <TimelineItem key={step.label} step={index + 1}>
            <TimelineHeader>
              <TimelineSeparator />
              <TimelineIndicator />
              <TimelineDate dateTime={step.at ?? undefined}>
                {step.at ? formatTimelineTimestamp(step.at) : "-"}
              </TimelineDate>
            </TimelineHeader>
            <TimelineTitle>{step.label}</TimelineTitle>
          </TimelineItem>
        ))}
      </Timeline>

      <DescriptionList orientation="horizontal" size="sm">
        <DescriptionTerm>Duration</DescriptionTerm>
        <DescriptionDetails className="font-mono">
          {duration}
        </DescriptionDetails>
        {run.parent_run_id ? (
          <>
            <DescriptionTerm>Started by run</DescriptionTerm>
            <DescriptionDetails>
              <RunLink id={run.parent_run_id} />
            </DescriptionDetails>
          </>
        ) : null}
        {run.replay_of_run_id ? (
          <>
            <DescriptionTerm>Replay of</DescriptionTerm>
            <DescriptionDetails>
              <RunLink id={run.replay_of_run_id} />
            </DescriptionDetails>
          </>
        ) : null}
        {run.schedule_id ? (
          <>
            <DescriptionTerm>Schedule</DescriptionTerm>
            <DescriptionDetails>
              {run.schedule_name || run.schedule_id}
            </DescriptionDetails>
          </>
        ) : null}
        {Object.entries(run.labels ?? {}).map(([name, value]) => (
          <Fragment key={name}>
            <DescriptionTerm>{name}</DescriptionTerm>
            <DescriptionDetails>{value}</DescriptionDetails>
          </Fragment>
        ))}
      </DescriptionList>
    </div>
  );
}

function LogViewer({
  events,
  isError,
  isLoading,
  logText,
}: {
  events: RunEvent[];
  isError: boolean;
  isLoading: boolean;
  logText: string;
}) {
  if (isError) {
    return (
      <Empty border={false}>
        <EmptyHeader>
          <EmptyTitle>Log events unavailable</EmptyTitle>
          <EmptyDescription>
            Log events are unavailable right now.
          </EmptyDescription>
        </EmptyHeader>
      </Empty>
    );
  }

  if (events.length === 0) {
    return (
      <Empty border={false}>
        <EmptyHeader>
          <EmptyTitle>
            {isLoading ? "Loading log events" : "No log events"}
          </EmptyTitle>
          <EmptyDescription>
            {isLoading
              ? "Loading log events for this run."
              : "No log events for this run."}
          </EmptyDescription>
        </EmptyHeader>
      </Empty>
    );
  }

  return <CodeBlock code={logText} maxHeight={500} wrap />;
}
