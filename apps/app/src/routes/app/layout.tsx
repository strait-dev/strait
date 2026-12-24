import {
  SidebarInset,
  SidebarProvider,
  SidebarTrigger,
} from "@setluca/ui/components/sidebar";
import { useQueryClient } from "@tanstack/react-query";
import { createFileRoute, Outlet, redirect } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import ErrorComponent from "@/components/common/error-component";
import HeaderBreadcrumb from "@/components/common/header-breadcrumb";
import HeaderUserMenu from "@/components/common/header-user-menu";
import { LoadingLine } from "@/components/common/loading-line";
import { CONTENT_ID, PageFrame } from "@/components/common/page-frame";
import Sidebar from "@/components/common/sidebar";
import ThemeToggle from "@/components/common/theme-toggle";
import FeedbackDialog from "@/components/help/feedback-dialog";
import SupportDialog from "@/components/help/support-dialog";
import { usePostHog } from "@/components/providers/posthog-provider";
import { projectsQueryOptions } from "@/hooks/api/use-projects";
import { membersQueryOptions } from "@/hooks/auth/use-member";
import {
  organizationQueryOptions,
  organizationsQueryOptions,
} from "@/hooks/auth/use-organization";
import { projectPermissionsQueryOptions } from "@/hooks/auth/use-project-permissions";
import { startLiveUpdates } from "@/lib/live-updates";
import { setSentryUser } from "@/lib/sentry";
import { consumeUtmParams, utmToSetOnce } from "@/lib/utm";
import type { RouterContext, Session } from "@/routes/__root";

export type AppRouteContext = RouterContext & {
  session: NonNullable<Session>;
};

export const Route = createFileRoute("/app")({
  codeSplitGroupings: [],
  beforeLoad: ({ context, location }) => {
    // The root route has just read the session for this same visit.
    const { session } = context;
    if (!session) {
      throw redirect({
        to: "/login",
        search: {
          redirect: location.href,
        },
      });
    }

    // Legacy users who signed up before auto-workspace creation may not
    // have an organization yet. The user.create.after hook handles new
    // signups; this path only runs for pre-existing accounts.

    return { session };
  },
  loader: async ({ context }) => {
    const { session } = context as AppRouteContext;
    if (!session) {
      throw new Error("Session unexpectedly null in loader");
    }

    setSentryUser(session);

    const defaultOrgId = session.user.defaultOrganizationId;

    const activeProjectId = session.user.activeProjectId;

    let hasOrganization = !!defaultOrgId;

    // The shell of every page asks for these two. A page opens without them, so
    // a failure is not tried again here: the browser does that.
    const forShell = Promise.all([
      defaultOrgId
        ? context.queryClient.prefetchQuery({
            ...membersQueryOptions({ organizationId: defaultOrgId }),
            retry: false,
          })
        : undefined,
      activeProjectId
        ? context.queryClient.prefetchQuery({
            ...projectPermissionsQueryOptions(activeProjectId),
            retry: false,
          })
        : undefined,
    ]);

    const results = await Promise.allSettled([
      context.queryClient.ensureQueryData(organizationsQueryOptions()),
      defaultOrgId
        ? context.queryClient.ensureQueryData(
            organizationQueryOptions(defaultOrgId)
          )
        : Promise.resolve(),
      defaultOrgId
        ? context.queryClient.ensureQueryData(
            projectsQueryOptions(defaultOrgId)
          )
        : Promise.resolve(),
      forShell,
    ]);

    // If the org query failed, mark organization as unavailable
    if (results[1].status === "rejected") {
      hasOrganization = false;
    }

    return {
      session,
      hasOrganization,
      hasProject: hasOrganization && !!activeProjectId,
    };
  },
  errorComponent: ErrorComponent,
  component: RouteComponent,
});

function RouteComponent() {
  const { session } = Route.useLoaderData();
  const posthog = usePostHog();
  const hasIdentifiedRef = useRef(false);

  useEffect(() => {
    if (hasIdentifiedRef.current || !posthog || !session?.user?.id) {
      return;
    }

    const organizationId = session.user.defaultOrganizationId;

    posthog.identify(session.user.id, {
      organization_id: organizationId || undefined,
    });

    if (organizationId) {
      posthog.group("organization", organizationId, {});
    }

    const utm = consumeUtmParams();
    const setOnce: Record<string, string> = {
      initial_signup_date: new Date(session.user.createdAt).toISOString(),
      ...(utm ? utmToSetOnce(utm) : {}),
    };
    posthog.setPersonProperties({}, setOnce);

    hasIdentifiedRef.current = true;
  }, [posthog, session]);

  const queryClient = useQueryClient();
  const activeProjectId = session.user.activeProjectId;
  useEffect(
    () => (activeProjectId ? startLiveUpdates(queryClient) : undefined),
    [activeProjectId, queryClient]
  );

  return (
    <SidebarProvider>
      <a
        className="fixed start-3 top-3 z-50 -translate-y-20 rounded-lg bg-foreground px-3 py-2 font-medium text-background text-sm focus-visible:translate-y-0 focus-visible:outline-focus"
        href={`#${CONTENT_ID}`}
      >
        Skip to content
      </a>
      <Sidebar session={session} />
      <SidebarInset className="min-w-0">
        <header className="sticky top-0 z-30 flex h-14 shrink-0 items-center justify-between gap-2 rounded-t-[inherit] border-b bg-background pr-3 pl-4 md:pr-6 md:pl-6">
          <div className="flex min-w-0 items-center gap-2">
            <SidebarTrigger className="-ml-2 shrink-0 text-muted-foreground" />
            <HeaderBreadcrumb user={session.user} />
          </div>
          <div className="flex shrink-0 items-center gap-1 [&>button]:text-muted-foreground">
            <ThemeToggle />
            <FeedbackDialog />
            <SupportDialog />
            <span className="ml-1">
              <HeaderUserMenu user={session.user} />
            </span>
          </div>
          <LoadingLine />
        </header>
        <PageFrame>
          <Outlet />
        </PageFrame>
      </SidebarInset>
    </SidebarProvider>
  );
}
