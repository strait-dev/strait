import { HugeiconsIcon } from "@hugeicons/react";
import { Shell } from "@setluca/ui/components/shell";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute, notFound } from "@tanstack/react-router";
import ApiKeysManagement from "@/components/(settings)/api-keys-management";
import DeleteOrganization from "@/components/(settings)/delete-organization";
import OrganizationInfo from "@/components/(settings)/organization-info";
import PendingInvitations from "@/components/(settings)/pending-invitations";
import TeamMembers from "@/components/(settings)/team-members";
import DefaultCatchBoundary from "@/components/common/default-catch-boundary";
import NotFound from "@/components/common/not-found";
import { PageHeading } from "@/components/common/page-heading";
import { organizationQueryOptions } from "@/hooks/auth/use-organization";
import { useOrganizationRole } from "@/hooks/auth/use-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { BuildingIcon, KeyIcon, UsersIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/org/$id")({
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    const organization = await context.queryClient.ensureQueryData(
      organizationQueryOptions(params.id)
    );
    if (!organization) {
      throw notFound();
    }
    return { session };
  },
  head: () => ({ meta: seo({ title: "Organization" }) }),
  errorComponent: DefaultCatchBoundary,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  const { session } = Route.useLoaderData();
  const params = Route.useParams();
  const organizationId = params.id;
  const isHydrated = useIsHydrated();
  const { data: organization } = useQuery(
    organizationQueryOptions(organizationId)
  );
  const { isAdmin, isOwner } = useOrganizationRole(
    organizationId,
    session.user.id
  );

  return (
    <Shell>
      <PageHeading
        description="Its name, its API keys and the people in it."
        title="Organization"
      />
      <div className="flex w-full flex-col gap-6">
        <Tabs className="w-full" defaultValue="organization">
          <TabsList>
            <TabsTrigger
              className="flex items-center gap-2"
              disabled={!isHydrated}
              value="organization"
            >
              <HugeiconsIcon className="size-4" icon={BuildingIcon} />
              Organization
            </TabsTrigger>
            <TabsTrigger
              className="flex items-center gap-2"
              disabled={!isHydrated}
              value="api-keys"
            >
              <HugeiconsIcon className="size-4" icon={KeyIcon} />
              API keys
            </TabsTrigger>
            <TabsTrigger
              className="flex items-center gap-2"
              disabled={!isHydrated}
              value="team"
            >
              <HugeiconsIcon className="size-4" icon={UsersIcon} />
              Team
            </TabsTrigger>
          </TabsList>

          <TabsContent
            className="mt-6 max-w-3xl space-y-6"
            value="organization"
          >
            <OrganizationInfo
              canEdit={isAdmin}
              organizationId={organizationId}
            />
            {isOwner && organization && (
              <DeleteOrganization
                organizationId={organizationId}
                organizationName={organization.name}
              />
            )}
          </TabsContent>

          <TabsContent className="mt-6 space-y-6" value="api-keys">
            <ApiKeysManagement projectId={session.user.activeProjectId} />
          </TabsContent>

          <TabsContent className="mt-6 space-y-6" value="team">
            <PendingInvitations />
            <TeamMembers
              currentUserId={session.user.id}
              organizationId={organizationId}
            />
          </TabsContent>
        </Tabs>
      </div>
    </Shell>
  );
}
