import { Separator } from "@setluca/ui/components/separator";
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
import Sidebar from "@/components/common/sidebar";
import ThemeToggle from "@/components/common/theme-toggle";
import FeedbackDialog from "@/components/help/feedback-dialog";
import SupportDialog from "@/components/help/support-dialog";
import { usePostHog } from "@/components/providers/posthog-provider";
import { projectsQueryOptions } from "@/hooks/api/use-projects";
import {
  organizationQueryOptions,
  organizationsQueryOptions,
} from "@/hooks/auth/use-organization";
import { ensureSession } from "@/lib/auth-handler";
import { startLiveUpdates } from "@/lib/live-updates";
import { setSentryUser } from "@/lib/sentry";
import { consumeUtmParams, utmToSetOnce } from "@/lib/utm";
import type { AuthUser, RouterContext, Session } from "@/routes/__root";

export type AppRouteContext = RouterContext & {
  session: NonNullable<Session>;
};

export const Route = createFileRoute("/app")({
  codeSplitGroupings: [],
  beforeLoad: async ({ context, location }) => {
    if (!context.isAuthenticated) {
      throw redirect({
        to: "/login",
        search: {
          redirect: location.href,
        },
      });
    }

    const sessionData = await ensureSession().catch(() => null);

    if (!sessionData) {
      throw redirect({
        to: "/login",
        search: { redirect: location.href },
      });
    }

    const session: NonNullable<Session> = {
      user: sessionData.user as AuthUser,
      session: sessionData.session,
    };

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
      <Sidebar session={session} />
      <SidebarInset>
        <div className="sticky top-0 z-30 shrink-0 rounded-t-[inherit] bg-background">
          <header className="flex h-14 items-center">
            <div className="w-full px-2">
              <div className="flex w-full items-center justify-between gap-2">
                <div className="flex min-w-0 items-center gap-3">
                  <SidebarTrigger className="-ml-1 text-muted-foreground group-data-[active=true]/menu-button:text-primary" />
                  <HeaderBreadcrumb />
                </div>
                <div className="flex shrink-0 items-center gap-1 sm:gap-2">
                  <ThemeToggle />
                  <span className="hidden sm:inline-flex">
                    <FeedbackDialog />
                  </span>
                  <SupportDialog />
                  <HeaderUserMenu user={session.user} />
                </div>
              </div>
            </div>
          </header>
          <Separator />
        </div>
        <div
          className="flex flex-1 flex-col gap-4 pt-2"
          {...{ "vaul-drawer-wrapper": "" }}
        >
          <Outlet />
        </div>
      </SidebarInset>
    </SidebarProvider>
  );
}
