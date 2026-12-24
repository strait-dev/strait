import { HugeiconsIcon } from "@hugeicons/react";
import { Shell } from "@setluca/ui/components/shell";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import Account from "@/components/(settings)/account";
import { AuthorizedApps } from "@/components/(settings)/authorized-apps";
import ErrorComponent from "@/components/common/error-component";
import NotFound from "@/components/common/not-found";
import { PageHeading } from "@/components/common/page-heading";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import {
  oauthConsentsQueryOptions,
  showAuthorizedApps,
} from "@/hooks/api/use-oauth-consents";
import { LinkSquareIcon, UserIcon } from "@/lib/icons";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

export const Route = createFileRoute("/app/settings/")({
  loader: ({ context }) => {
    const { session } = context as AppRouteContext;
    return {
      session,
    };
  },
  head: () => ({ meta: seo({ title: "Settings" }) }),
  errorComponent: ErrorComponent,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  usePageEvent("settings_viewed");
  const { session } = Route.useLoaderData();
  const { data: apps } = useQuery(oauthConsentsQueryOptions());
  const showApps = showAuthorizedApps(apps);

  return (
    <Shell>
      <PageHeading
        description="Your name, your password and how you sign in."
        title="Settings"
      />
      <Tabs className="w-full" defaultValue="account">
        {/* One tab alone is no choice. A screen reader still finds the name of the panel. */}
        <div className={showApps ? undefined : "sr-only"}>
          {" "}
          <TabsList>
            <TabsTrigger className="flex items-center gap-2" value="account">
              <HugeiconsIcon className="size-4" icon={UserIcon} />
              Account
            </TabsTrigger>
            {showApps ? (
              <TabsTrigger className="flex items-center gap-2" value="apps">
                <HugeiconsIcon className="size-4" icon={LinkSquareIcon} />
                Authorized apps
              </TabsTrigger>
            ) : null}
          </TabsList>
        </div>

        <TabsContent
          className="max-w-3xl space-y-6 data-[apps]:mt-6"
          data-apps={showApps || undefined}
          value="account"
        >
          <Account user={session.user} />
        </TabsContent>

        {showApps ? (
          <TabsContent className="mt-6 max-w-3xl space-y-6" value="apps">
            <AuthorizedApps />
          </TabsContent>
        ) : null}
      </Tabs>
    </Shell>
  );
}
