import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import { Shell } from "@setluca/ui/components/shell";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import {
  ToggleGroup,
  ToggleGroupItem,
} from "@setluca/ui/components/toggle-group";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import { useState } from "react";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { PageHeading } from "@/components/common/page-heading";
import { RunValue } from "@/components/dashboard/run-value";
import { RunStory } from "@/components/run-graph/run-story";
import {
  TargetNames,
  useTargetName,
} from "@/components/run-history/target-names";
import { ReplayRun } from "@/components/runs/replay-run";
import { RunDetails } from "@/components/runs/run-kind-block";
import { TARGET_PAGES } from "@/components/runs/run-target";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type {
  PaginatedResponse,
  Run,
  RunEvent,
  RunStep,
} from "@/hooks/api/types";
import {
  runEventsQueryOptions,
  runGraphQueryOptions,
  runQueryOptions,
  runStepsQueryOptions,
  useCancelRun,
} from "@/hooks/api/use-runs";
import { prefetchTargets } from "@/hooks/api/use-targets";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { capitalize } from "@/lib/format";
import { XCircleIcon } from "@/lib/icons";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { canReplayRun } from "@/lib/resource-permissions";
import { shortRunId } from "@/lib/run-id";
import { runEnded, shownStatus } from "@/lib/run-status";
import { seo } from "@/lib/seo";
import { RUN_KIND_LABELS, triggerLabel } from "@/lib/status";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/runs/$id")({
  params: idParams("run"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    const { queryClient } = context;
    const loadRun = () =>
      queryClient.ensureQueryData(runQueryOptions(params.id));
    await loadEntityOrNotFound(
      "run",
      params.id,
      loadRun,
      () => queryClient.prefetchQuery(runEventsQueryOptions(params.id)),
      async () => {
        const { kind } = (await loadRun()) as Run;
        await Promise.all([
          prefetchTargets(queryClient, kind),
          kind !== "job" &&
            queryClient.prefetchQuery(runStepsQueryOptions(params.id)),
          kind === "pipeline" &&
            queryClient.prefetchQuery(runGraphQueryOptions(params.id)),
        ]);
      }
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

  const hasEnded = runEnded(run.status);
  const canCancel = !hasEnded && permissions.canWriteRuns;

  return (
    <Shell>
      <PageHeading
        actions={
          <>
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
                  {cancelRun.isPending ? "Canceling…" : "Cancel run"}
                </Button>
              </>
            )}
            {canCancel && !cancelDialogOpen && (
              <Button
                disabled={!isHydrated || cancelRun.isPending}
                onClick={() => setCancelDialogOpen(true)}
                variant="outline"
              >
                <HugeiconsIcon className="size-4" icon={XCircleIcon} />
                {cancelRun.isPending ? "Canceling…" : "Cancel"}
              </Button>
            )}
          </>
        }
        badge={<StatusBadge showDot status={shownStatus(run)} />}
        description={
          <>
            <Link
              className="underline underline-offset-4 hover:text-foreground"
              params={{ id: run.target.id }}
              to={TARGET_PAGES[run.target.kind]}
            >
              {RUN_KIND_LABELS[run.kind]}
            </Link>
            <span className="mx-2">·</span>
            <span className="break-all font-mono text-xs">{run.id}</span>
            <span className="mx-2">·</span>
            Started by: {triggerLabel(run.triggered_by)}
          </>
        }
        title={
          <TargetNames kinds={[run.target.kind]}>
            <RunTitle run={run} />
          </TargetNames>
        }
      />

      {/* Another run starts with nothing selected. */}
      <RunStory key={run.id} run={run} />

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
                    {capitalize(lvl)}
                  </ToggleGroupItem>
                ))}
              </ToggleGroup>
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

      <RunDetails run={run} />
    </Shell>
  );
}

/** The name of what ran, and the kind of it until the name is known. */
function RunTitle({ run }: { run: Run }) {
  return (
    useTargetName(run.target.id) ??
    `${RUN_KIND_LABELS[run.kind]} run ${shortRunId(run.id)}`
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

  return <CodeBlock code={logText} language="log" maxHeight={500} wrap />;
}
