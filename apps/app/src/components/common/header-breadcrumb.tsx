import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "@strait/ui/components/breadcrumb";
import { Link, useRouterState } from "@tanstack/react-router";
import { Fragment } from "react";
import { shortRunId } from "@/lib/run-id";

const ROUTE_LABELS: Record<string, string> = {
  app: "Home",
  dashboard: "Dashboard",
  jobs: "Jobs",
  pipelines: "Pipelines",
  runs: "Runs",
  approvals: "Approvals",
  schedules: "Schedules",
  dlq: "Dead letter queue",
  logs: "Logs",
  events: "Events",
  webhooks: "Webhooks",
  settings: "Settings",
  org: "Organization",
  analytics: "Analytics",
  usage: "Usage",
  new: "New",
};

/** Labels a path segment that looks like an id, shortening long ones. */
function idSegmentLabel(segment: string, previous: string | undefined) {
  if (segment.length <= 12) {
    return segment;
  }
  // Run ids share their leading characters, so show their tail instead.
  if (previous === "runs") {
    return shortRunId(segment);
  }
  return `${segment.slice(0, 8)}...`;
}

const HeaderBreadcrumb = () => {
  const pathname = useRouterState({
    select: (s) => s.location.pathname,
  });

  const segments = pathname.split("/").filter(Boolean);

  // Remove "app" prefix; it's always there
  if (segments[0] === "app") {
    segments.shift();
  }

  const crumbs =
    segments.length === 0
      ? [{ label: "Overview", href: "/app", isPage: true }]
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

    const label =
      ROUTE_LABELS[segment] ?? idSegmentLabel(segment, segments[i - 1]);

    crumbs.push({ label, href, isPage });
  }

  return (
    <Breadcrumb className="min-w-0">
      <BreadcrumbList className="flex-nowrap overflow-hidden">
        {crumbs.map((crumb, i) => (
          <Fragment key={crumb.href}>
            {i > 0 && <BreadcrumbSeparator />}
            <BreadcrumbItem>
              {crumb.isPage ? (
                <BreadcrumbPage className="font-medium text-sm">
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
