import { HugeiconsIcon } from "@hugeicons/react";
import { Shell } from "@strait/ui/components/shell";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@strait/ui/components/tabs";
import { createFileRoute } from "@tanstack/react-router";
import Account from "@/components/(settings)/account";
import { AuthorizedApps } from "@/components/(settings)/authorized-apps";
import DefaultCatchBoundary from "@/components/common/default-catch-boundary";
import NotFound from "@/components/common/not-found";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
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
  errorComponent: DefaultCatchBoundary,
  notFoundComponent: () => <NotFound />,
  component: RouteComponent,
});

function RouteComponent() {
  usePageEvent("settings_viewed");
  const { session } = Route.useLoaderData();

  return (
    <Shell>
      <h1 className="sr-only">Settings</h1>
      <div className="flex w-full flex-col gap-6">
        <Tabs className="w-full" defaultValue="account">
          <TabsList>
            <TabsTrigger className="flex items-center gap-2" value="account">
              <HugeiconsIcon className="size-4" icon={UserIcon} />
              Account
            </TabsTrigger>
            <TabsTrigger className="flex items-center gap-2" value="apps">
              <HugeiconsIcon className="size-4" icon={LinkSquareIcon} />
              Authorized apps
            </TabsTrigger>
          </TabsList>

          <TabsContent className="mt-6 space-y-6" value="account">
            <Account user={session.user} />
          </TabsContent>

          <TabsContent className="mt-6 space-y-6" value="apps">
            <AuthorizedApps />
          </TabsContent>
        </Tabs>
      </div>
    </Shell>
  );
}
