import { Button } from "@setluca/ui/components/button";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery, useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import { useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import { EnvironmentSecrets } from "@/components/environments/environment-secrets";
import { EnvironmentStatus } from "@/components/environments/environment-status";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { PaginatedResponse } from "@/hooks/api/types";
import {
  type Environment,
  environmentQueryOptions,
  environmentsQueryOptions,
  useDeleteEnvironment,
  useSetEnvironmentArchived,
} from "@/hooks/api/use-environments";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { loadEntityOrNotFound } from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/environments/$id")({
  params: idParams("env"),
  loader: async ({ context, params }) => {
    const { queryClient, session } = context as AppRouteContext;
    await loadEntityOrNotFound("env", params.id, () =>
      queryClient.ensureQueryData(environmentQueryOptions(params.id))
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Environment" }) }),
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  notFoundComponent: () => (
    <Shell>
      <EntityNotFound backTo="/app/environments" entity="Environment" />
    </Shell>
  ),
  component: EnvironmentPage,
});

/** The buttons that take an environment out of use, and the questions they ask. */
function EnvironmentActions({ environment }: { environment: Environment }) {
  const isHydrated = useIsHydrated();
  const navigate = Route.useNavigate();
  const setArchived = useSetEnvironmentArchived();
  const deleteEnvironment = useDeleteEnvironment();
  const [asks, setAsks] = useState<"archive" | "delete" | null>(null);
  const { archived_at: archivedAt, id, name } = environment;
  const disabled =
    !isHydrated || setArchived.isPending || deleteEnvironment.isPending;

  return (
    <div className="flex flex-wrap gap-2">
      <Button
        disabled={disabled}
        onClick={() =>
          archivedAt
            ? setArchived.mutate({ id, archived: false })
            : setAsks("archive")
        }
        variant="outline"
      >
        {archivedAt ? "Unarchive" : "Archive"}
      </Button>
      {/* Every project keeps the three environments that it started with. */}
      {environment.is_standard ? null : (
        <Button
          disabled={disabled}
          onClick={() => setAsks("delete")}
          variant="outline"
        >
          Delete
        </Button>
      )}
      <ConfirmDelete
        action="Archive"
        description="Its jobs pause: no trigger and no schedule starts them. Runs that started before go on, and its secrets are kept."
        onClose={() => setAsks(null)}
        onConfirm={() => setArchived.mutate({ id, archived: true })}
        open={asks === "archive"}
        title={`Archive ${name}?`}
      />
      <ConfirmDelete
        description="Its secrets are deleted too. An environment that has jobs, or that another one takes variables from, cannot be deleted."
        onClose={() => setAsks(null)}
        onConfirm={() =>
          deleteEnvironment.mutate(
            { id },
            { onSuccess: () => navigate({ to: "/app/environments" }) }
          )
        }
        open={asks === "delete"}
        title={`Delete ${name}?`}
      />
    </div>
  );
}

function EnvironmentPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("environment_detail_viewed");
  const { data: environment } = useSuspenseQuery(
    environmentQueryOptions(id)
  ) as { data: Environment };
  const { data: all } = useQuery({
    ...environmentsQueryOptions(),
    enabled: !!environment.parent_id,
  }) as { data: PaginatedResponse<Environment> | undefined };
  const { isReady, permissions } = useProjectPermissions(
    session.user.activeProjectId
  );
  const parent = all?.data.find(
    ({ id: other }) => other === environment.parent_id
  );
  const own = new Set(environment.variable_keys);
  const inherited = (environment.resolved_variable_keys ?? []).filter(
    (key) => !own.has(key)
  );

  return (
    <Shell>
      <div className="flex flex-col gap-3 pt-4 pb-6 sm:flex-row sm:items-start sm:justify-between">
        <div className="flex flex-col gap-1.5">
          <div className="flex items-center gap-3">
            <h1 className="text-balance text-h4">{environment.name}</h1>
            <EnvironmentStatus environment={environment} />
          </div>
          <p className="font-mono text-muted-foreground text-sm">
            {environment.slug}
          </p>
        </div>
        {permissions.canWriteEnvironments ? (
          <EnvironmentActions environment={environment} />
        ) : null}
      </div>

      {environment.archived_at ? (
        <p className="pb-4 text-muted-foreground text-sm">
          The jobs of this environment are paused.
        </p>
      ) : null}
      {parent ? (
        <p className="pb-4 text-muted-foreground text-sm">
          Takes variables from{" "}
          <Link
            className="text-foreground underline underline-offset-4"
            params={{ id: parent.id }}
            to="/app/environments/$id"
          >
            {parent.name}
          </Link>
          {inherited.length > 0 ? (
            <>
              : <span className="font-mono">{inherited.join(", ")}</span>
            </>
          ) : null}
        </p>
      ) : null}

      {permissions.canReadSecrets ? (
        <EnvironmentSecrets environmentId={id} permissions={permissions} />
      ) : null}
      {isReady && !permissions.canReadSecrets ? (
        <p className="text-muted-foreground text-sm">
          Your role does not let you see the names of the secrets.
        </p>
      ) : null}
    </Shell>
  );
}
