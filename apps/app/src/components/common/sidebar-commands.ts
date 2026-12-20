import type { ProjectPermissionFlags } from "@/hooks/auth/use-project-permissions";
import {
  AlertIcon,
  BriefcaseIcon,
  CheckCircleIcon,
  ClockIcon,
  CoinsIcon,
  DashboardIcon,
  FileTextIcon,
  LayersIcon,
  PauseActionIcon,
  PipelineIcon,
  PlayActionIcon,
  SettingsOutlineIcon,
  SparklesIcon,
  TrendingUpIcon,
  UserIcon,
  WebhookIcon,
  ZapIcon,
} from "@/lib/icons";
import {
  jobResourcePermissions,
  pipelineResourcePermissions,
  scheduleResourcePermissions,
} from "@/lib/resource-permissions";

export type NavItem = {
  title: string;
  url: string;
  icon: typeof DashboardIcon;
  exact?: boolean;
  /** Leaves the item out for a person without the permission. */
  requires?: Exclude<keyof ProjectPermissionFlags, "permissions">;
};

export type SidebarCommandItem = {
  label: string;
  href?: string;
  url?: string;
  icon?: typeof DashboardIcon;
  shortcut?: string;
  keywords?: string[];
};

export type SidebarCommandGroup = {
  heading: string;
  items: SidebarCommandItem[];
};

export const mainNav: NavItem[] = [
  {
    title: "Getting started",
    url: "/app",
    icon: SparklesIcon,
    exact: true,
  },
  { title: "Dashboard", url: "/app/dashboard", icon: DashboardIcon },
  { title: "Analytics", url: "/app/analytics", icon: TrendingUpIcon },
  { title: "Jobs", url: "/app/jobs", icon: BriefcaseIcon },
  { title: "Pipelines", url: "/app/pipelines", icon: PipelineIcon },
  { title: "Runs", url: "/app/runs", icon: PlayActionIcon },
  { title: "Approvals", url: "/app/approvals", icon: CheckCircleIcon },
  { title: "Schedules", url: "/app/schedules", icon: ClockIcon },
  { title: "Dead letters", url: "/app/dlq", icon: AlertIcon },
];

export const observabilityNav: NavItem[] = [
  { title: "Events", url: "/app/events", icon: LayersIcon },
  { title: "Waits", url: "/app/waits", icon: PauseActionIcon },
  { title: "Event triggers", url: "/app/event-triggers", icon: ZapIcon },
  { title: "Webhooks", url: "/app/webhooks", icon: WebhookIcon },
  {
    title: "Log drains",
    url: "/app/log-drains",
    icon: FileTextIcon,
    requires: "canWriteLogDrains",
  },
  { title: "Usage", url: "/app/usage", icon: CoinsIcon },
];

/** The items the person may open. */
export function visibleNav(
  items: NavItem[],
  permissions: ProjectPermissionFlags
): NavItem[] {
  return items.filter(({ requires }) => !requires || permissions[requires]);
}

export function buildQuickCreateCommands(
  permissions: ProjectPermissionFlags
): SidebarCommandItem[] {
  const jobActions = jobResourcePermissions(permissions);
  const pipelineActions = pipelineResourcePermissions(permissions);
  const items: SidebarCommandItem[] = [];

  if (jobActions.canCreate) {
    items.push({
      label: "Create job",
      href: "/app/jobs?create=1",
      icon: BriefcaseIcon,
      shortcut: "⌘N",
      keywords: ["new", "create", "add"],
    });
  }

  if (scheduleResourcePermissions(permissions).canCreate) {
    items.push({
      label: "Create schedule",
      href: "/app/schedules?create=1",
      icon: ClockIcon,
      keywords: ["new", "create", "add", "cron"],
    });
  }

  if (pipelineActions.canCreate) {
    items.push({
      label: "Create pipeline",
      href: "/app/pipelines?create=1",
      icon: PipelineIcon,
      keywords: ["new", "create", "add", "pipeline"],
    });
  }

  return items;
}

export function buildSidebarCommandGroups(
  permissions: ProjectPermissionFlags,
  orgSettingsRoute: string
): SidebarCommandGroup[] {
  const groups: SidebarCommandGroup[] = [
    {
      heading: "Navigation",
      items: visibleNav([...mainNav, ...observabilityNav], permissions).map(
        (item) => ({
          label: item.title,
          url: item.url,
          icon: item.icon,
          keywords: [item.title.toLowerCase()],
        })
      ),
    },
    {
      heading: "Settings",
      items: [
        {
          label: "Account settings",
          url: "/app/settings",
          icon: UserIcon,
          keywords: ["profile", "password", "email", "account"],
        },
        {
          label: "Organization settings",
          url: orgSettingsRoute,
          icon: SettingsOutlineIcon,
          keywords: ["org", "team", "members"],
        },
      ],
    },
  ];
  const quickActions = buildQuickCreateCommands(permissions);

  if (quickActions.length > 0) {
    groups.push({
      heading: "Quick actions",
      items: quickActions,
    });
  }

  return groups;
}

export function commandValue(item: SidebarCommandItem) {
  return item.keywords ? [item.label, ...item.keywords].join(" ") : item.label;
}
