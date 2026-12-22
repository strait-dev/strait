import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { Shell } from "@setluca/ui/components/shell";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@setluca/ui/components/table";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import InlineError from "@/components/common/inline-error";
import { RelativeTime } from "@/components/common/relative-time";
import { RecentRuns } from "@/components/runs/recent-runs";
import { TargetSchedules } from "@/components/schedules/target-schedules";
import { TriggerWorkflow } from "@/components/workflows/trigger-workflow";
import { WorkflowStatus } from "@/components/workflows/workflow-status";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  useSetWorkflowArchived,
  useSetWorkflowEnabled,
  type Workflow,
  type WorkflowVersion,
  workflowQueryOptions,
  workflowVersionsQueryOptions,
} from "@/hooks/api/use-workflows";
import {
  type ProjectPermissionFlags,
  useProjectPermissions,
} from "@/hooks/auth/use-project-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { formatLimit } from "@/lib/format";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { scheduleResourcePermissions } from "@/lib/resource-permissions";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/workflows/$id")({
  params: idParams("wf"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    await loadEntityOrNotFound("wf", params.id, () =>
      context.queryClient.ensureQueryData(workflowQueryOptions(params.id))
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Workflow" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/workflows" entity="Workflow" />
    </Shell>
  ),
  component: WorkflowDetailPage,
});

const VERSION_GONE = {
  move_on: "Moves on to the version that answers",
  hold: "Waits for its version",
} as const satisfies Record<Workflow["version_gone_policy"], string>;

/** The buttons that start a run and that take the workflow in and out of use. */
function WorkflowActions({
  permissions,
  workflow,
}: {
  permissions: ProjectPermissionFlags;
  workflow: Workflow;
}) {
  const isHydrated = useIsHydrated();
  const setEnabled = useSetWorkflowEnabled();
  const setArchived = useSetWorkflowArchived();
  const { id, enabled } = workflow;
  const isArchived = !!workflow.archived_at;
  const disabled = !isHydrated || setEnabled.isPending || setArchived.isPending;

  return (
    <div className="flex flex-wrap gap-2">
      {permissions.canTriggerWorkflows && enabled && !isArchived ? (
        <TriggerWorkflow workflow={workflow} />
      ) : null}
      {permissions.canWriteWorkflows && !isArchived ? (
        <Button
          disabled={disabled}
          onClick={() => setEnabled.mutate({ id, enabled: !enabled })}
          variant="outline"
        >
          {enabled ? "Turn off" : "Turn on"}
        </Button>
      ) : null}
      {permissions.canWriteWorkflows ? (
        <Button
          disabled={disabled}
          onClick={() => setArchived.mutate({ id, archived: !isArchived })}
          variant="outline"
        >
          {isArchived ? "Unarchive" : "Archive"}
        </Button>
      ) : null}
    </div>
  );
}

function WorkflowDetailPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("workflow_detail_viewed", { workflow_id: id });
  const { data: workflow } = useSuspenseQuery(workflowQueryOptions(id)) as {
    data: Workflow;
  };
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const version = workflow.current_version;
  const isArchived = !!workflow.archived_at;

  return (
    <Shell>
      <div className="flex flex-col gap-3 pt-4 pb-4 sm:flex-row sm:items-start sm:justify-between">
        <div className="flex flex-col gap-1.5">
          <div className="flex items-center gap-3">
            <h1 className="text-balance text-h4">
              {version?.name || workflow.slug}
            </h1>
            <WorkflowStatus workflow={workflow} />
          </div>
          <p className="text-pretty text-muted-foreground text-sm">
            {version?.description || (
              <span className="font-mono">{workflow.slug}</span>
            )}
          </p>
        </div>
        <WorkflowActions permissions={permissions} workflow={workflow} />
      </div>

      {isArchived || !workflow.enabled ? (
        <p className="pb-4 text-muted-foreground text-sm">
          This workflow takes no triggers and its schedules do not fire. Runs
          that started before go on.
        </p>
      ) : null}

      <div className="grid gap-6 lg:grid-cols-2">
        <Card>
          <CardHeader className="pb-3">
            <CardTitle>Configuration</CardTitle>
          </CardHeader>
          <CardContent>
            <DescriptionList orientation="horizontal" size="sm">
              <DescriptionTerm>Slug</DescriptionTerm>
              <DescriptionDetails className="font-mono">
                {workflow.slug}
              </DescriptionDetails>
              <DescriptionTerm>Code version</DescriptionTerm>
              <DescriptionDetails className="break-all font-mono">
                {version?.code_version ?? "-"}
              </DescriptionDetails>
              {version?.mode === "worker" ? (
                <>
                  <DescriptionTerm>Worker queue</DescriptionTerm>
                  <DescriptionDetails className="font-mono">
                    {version.queue ?? "-"}
                  </DescriptionDetails>
                </>
              ) : (
                <>
                  <DescriptionTerm>Endpoint</DescriptionTerm>
                  <DescriptionDetails className="break-all font-mono">
                    {version?.url ?? "-"}
                  </DescriptionDetails>
                </>
              )}
              <DescriptionTerm>Runs at once</DescriptionTerm>
              <DescriptionDetails>
                {formatLimit(workflow.max_concurrency)}
              </DescriptionDetails>
              <DescriptionTerm>Runs at once per key</DescriptionTerm>
              <DescriptionDetails>
                {formatLimit(workflow.max_concurrency_per_key)}
              </DescriptionDetails>
              <DescriptionTerm>When its version is gone</DescriptionTerm>
              <DescriptionDetails>
                {VERSION_GONE[workflow.version_gone_policy]}
              </DescriptionDetails>
            </DescriptionList>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-3">
            <CardTitle>Recent runs</CardTitle>
            <Button
              render={
                <Link
                  search={{ kind: "workflow", target: id, nested: true }}
                  to="/app/runs"
                />
              }
              variant="outline"
            >
              See all runs
            </Button>
          </CardHeader>
          <CardContent>
            <RecentRuns targetId={id} />
          </CardContent>
        </Card>
      </div>

      <div className="mt-6 space-y-6">
        <WorkflowVersions current={version?.id} id={id} />
        <TargetSchedules
          canCreate={scheduleResourcePermissions(permissions).kinds.includes(
            "workflow"
          )}
          target={{ kind: "workflow", id }}
        />
      </div>
    </Shell>
  );
}

/** The code versions that were deployed, newest first. */
function WorkflowVersions({ id, current }: { id: string; current?: string }) {
  const { data, isError, refetch } = useQuery({
    ...workflowVersionsQueryOptions(id),
    throwOnError: false,
  }) as {
    data: PaginatedResponse<WorkflowVersion> | undefined;
    isError: boolean;
    refetch: () => void;
  };
  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle>Code versions</CardTitle>
      </CardHeader>
      <CardContent>
        {isError ? (
          <InlineError
            message="The versions could not be read"
            onRetry={() => refetch()}
          />
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Version</TableHead>
                <TableHead>Runs on</TableHead>
                <TableHead>Deployed</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {(data?.data ?? []).map((version) => (
                <TableRow key={version.id}>
                  <TableCell className="font-mono text-sm">
                    {version.code_version}
                    {version.id === current ? (
                      <span className="ml-2 font-sans text-muted-foreground text-xs">
                        current
                      </span>
                    ) : null}
                  </TableCell>
                  <TableCell>
                    {version.mode === "worker" ? "Worker" : "HTTP"}
                  </TableCell>
                  <TableCell>
                    <RelativeTime value={version.created_at} />
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
        {data?.has_more ? (
          <p className="mt-3 text-muted-foreground text-sm">
            Only the newest {data.data.length} are shown.
          </p>
        ) : null}
      </CardContent>
    </Card>
  );
}
