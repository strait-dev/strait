import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "@setluca/ui/components/breadcrumb";
import { useSidebar } from "@setluca/ui/components/sidebar";
import { useQuery } from "@tanstack/react-query";
import { Link, useRouterState } from "@tanstack/react-router";
import { Fragment } from "react";
import { projectsQueryOptions } from "@/hooks/api/use-projects";
import { shortRunId } from "@/lib/run-id";
import type { AuthUser } from "@/routes/__root";

const ROUTE_LABELS: Record<string, string> = {
  app: "Home",
  dashboard: "Dashboard",
  jobs: "Jobs",
  pipelines: "Pipelines",
  workflows: "Workflows",
  deployments: "Deployments",
  runs: "Runs",
  approvals: "Approvals",
  schedules: "Schedules",
  dlq: "Dead letters",
  events: "Events",
  waits: "Waits",
  "event-triggers": "Event triggers",
  "log-drains": "Log drains",
  webhooks: "Webhooks",
  workers: "Workers",
  environments: "Environments",
  notifications: "Notifications",
  "audit-log": "Audit log",
  settings: "Settings",
  org: "Organization",
  analytics: "Analytics",
  usage: "Usage",
  new: "New",
};

/** Labels a path segment that looks like an id, shortening long ones. */
function idSegmentLabel(segment: string) {
  if (segment.length <= 12) {
    return segment;
  }
  return shortRunId(segment);
}

/** The project is named in the side menu, and here when that menu is out of sight. A phone has room for the page only. */
function ProjectCrumb({ user }: { user: AuthUser }) {
  const { isMobile, state } = useSidebar();
  const { data: projects } = useQuery(
    projectsQueryOptions(user.defaultOrganizationId ?? "")
  );
  const project = projects?.find(({ id }) => id === user.activeProjectId);

  if (!project || (state === "expanded" && !isMobile)) {
    return null;
  }
  return (
    <>
      <BreadcrumbItem className="hidden min-w-0 max-w-32 sm:inline-flex">
        <span className="truncate" title={project.name}>
          {project.name}
        </span>
      </BreadcrumbItem>
      <BreadcrumbSeparator className="hidden sm:inline-flex" />
    </>
  );
}

const HeaderBreadcrumb = ({ user }: { user: AuthUser }) => {
  const pathname = useRouterState({
    // The address changes before the page does, and this names what is on the page.
    select: (s) => (s.resolvedLocation ?? s.location).pathname,
  });

  const segments = pathname.split("/").filter(Boolean);

  // Remove "app" prefix; it's always there
  if (segments[0] === "app") {
    segments.shift();
  }

  const crumbs =
    segments.length === 0
      ? [{ label: "Getting started", href: "/app", isPage: true }]
      : [];

  for (let i = 0; i < segments.length; i++) {
    const segment = segments[i];
    const href = `/app/${segments.slice(0, i + 1).join("/")}`;
    const isPage = i === segments.length - 1;

    // Skip "org" segment; use the next segment (org ID) contextually
    if (segment === "org") {
      continue;
    }

    // If previous segment was "org", this is the org ID; label it
    if (i > 0 && segments[i - 1] === "org") {
      crumbs.push({
        label: "Organization settings",
        href,
        isPage,
      });
      continue;
    }

    // No page lists the projects, so their settings are one crumb
    if (segments[0] === "projects") {
      if (isPage) {
        crumbs.push({ label: "Project settings", href, isPage });
      }
      continue;
    }

    // A worker has the name that its process gave it
    if (segments[i - 1] === "workers") {
      crumbs.push({ label: decodeURIComponent(segment), href, isPage });
      continue;
    }

    const label = ROUTE_LABELS[segment] ?? idSegmentLabel(segment);

    crumbs.push({ label, href, isPage });
  }

  return (
    <Breadcrumb className="min-w-0">
      <BreadcrumbList className="flex-nowrap overflow-hidden text-label">
        <ProjectCrumb user={user} />
        {crumbs.map((crumb, i) => (
          <Fragment key={crumb.href}>
            {i > 0 && <BreadcrumbSeparator />}
            <BreadcrumbItem className={crumb.isPage ? "min-w-0" : "shrink-0"}>
              {crumb.isPage ? (
                <BreadcrumbPage
                  className="truncate font-medium"
                  title={crumb.label}
                >
                  {crumb.label}
                </BreadcrumbPage>
              ) : (
                <BreadcrumbLink render={<Link to={crumb.href} />}>
                  {crumb.label}
                </BreadcrumbLink>
              )}
            </BreadcrumbItem>
          </Fragment>
        ))}
      </BreadcrumbList>
    </Breadcrumb>
  );
};

export default HeaderBreadcrumb;
