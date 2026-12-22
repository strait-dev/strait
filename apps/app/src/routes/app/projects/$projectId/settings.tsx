import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { CopyField } from "@setluca/ui/components/copy-field";
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
} from "@setluca/ui/components/field";
import { Input } from "@setluca/ui/components/input";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { useState } from "react";
import DefaultCatchBoundary from "@/components/common/default-catch-boundary";
import EntityNotFound from "@/components/common/entity-not-found";
import NotFound from "@/components/common/not-found";
import { PageHeading } from "@/components/common/page-heading";
import type { Project } from "@/hooks/api/types";
import {
  projectsQueryOptions,
  useRenameProject,
} from "@/hooks/api/use-projects";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { publicId } from "@/lib/public-id";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/projects/$projectId/settings")({
  loader: async ({ context }) => {
    const { queryClient, session } = context as AppRouteContext;
    const organizationId = session.user.defaultOrganizationId;
    if (organizationId) {
      await queryClient.ensureQueryData(projectsQueryOptions(organizationId));
    }
    return { session };
  },
  head: () => ({ meta: seo({ title: "Project settings" }) }),
  errorComponent: DefaultCatchBoundary,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  const { projectId } = Route.useParams();
  const { session } = Route.useLoaderData();
  const { data: projects } = useQuery(
    projectsQueryOptions(session.user.defaultOrganizationId ?? "")
  ) as { data: Project[] | undefined };
  const { isReady, permissions } = useProjectPermissions(
    session.user.activeProjectId
  );
  const id = publicId("prj", projectId);
  const project = projects?.find((candidate) => candidate.id === id);
  // The permissions that are known are those of the project that is open.
  const isActive = publicId("prj", session.user.activeProjectId ?? "") === id;

  return (
    <Shell>
      {project ? (
        <>
          <PageHeading
            description="The name of the project, and the ID that your code uses."
            title="Project settings"
          />
          <GeneralSettings
            canRename={isActive && permissions.canManageProject}
            isReady={isReady}
            key={project.id}
            project={project}
          />
        </>
      ) : (
        <EntityNotFound backLabel="Back to the start" entity="Project" />
      )}
    </Shell>
  );
}

const SHORTEST_NAME = 2;

function GeneralSettings({
  canRename,
  isReady,
  project,
}: {
  canRename: boolean;
  isReady: boolean;
  project: Project;
}) {
  const isHydrated = useIsHydrated();
  const rename = useRenameProject();
  const [name, setName] = useState(project.name);
  const trimmed = name.trim();
  const tooShort = trimmed.length < SHORTEST_NAME;
  const unchanged = trimmed === project.name;

  return (
    <Card className="max-w-3xl">
      <CardHeader>
        <CardTitle>General</CardTitle>
        <CardDescription>
          {canRename || !isReady
            ? "The name is shown to everyone in the project."
            : "Only an admin of the open project changes its name."}
        </CardDescription>
      </CardHeader>
      <CardContent>
        <form
          className="flex max-w-lg flex-col gap-6"
          onSubmit={(event) => {
            event.preventDefault();
            rename.mutate({ projectId: project.id, name: trimmed });
          }}
        >
          <Field>
            <FieldLabel htmlFor="project-name">Name</FieldLabel>
            <Input
              aria-describedby={tooShort ? "project-name-error" : undefined}
              aria-invalid={tooShort}
              disabled={!(canRename && isHydrated)}
              id="project-name"
              onChange={(event) => setName(event.target.value)}
              value={name}
            />
            {tooShort ? (
              <FieldError id="project-name-error">
                Name must be at least 2 characters
              </FieldError>
            ) : null}
          </Field>
          <Field>
            <FieldLabel>Project ID</FieldLabel>
            <CopyField value={project.id} />
            <FieldDescription>
              The ID and the slug stay when the name changes.
            </FieldDescription>
          </Field>
          {canRename ? (
            <div>
              <Button
                disabled={
                  !isHydrated || tooShort || unchanged || rename.isPending
                }
                type="submit"
                variant="brand-solid"
              >
                {rename.isPending ? "Saving…" : "Save name"}
              </Button>
            </div>
          ) : null}
        </form>
      </CardContent>
    </Card>
  );
}
