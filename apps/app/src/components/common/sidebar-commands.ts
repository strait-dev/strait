import type { ProjectPermissionFlags } from "@/hooks/auth/use-project-permissions";
import {
  AlertIcon,
  AuditIcon,
  BriefcaseIcon,
  CheckCircleIcon,
  ClockIcon,
  CoinsIcon,
  DashboardIcon,
  DeploymentIcon,
  FileTextIcon,
  GlobeIcon,
  LayersIcon,
  NotificationIcon,
  PauseActionIcon,
  PipelineIcon,
  PlayActionIcon,
  SettingsOutlineIcon,
  SparklesIcon,
  TrendingUpIcon,
  UserIcon,
  WebhookIcon,
  WorkerIcon,
  WorkflowIcon,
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
  /** Leaves the item out for a person without the permission. */
  requires?: Exclude<keyof ProjectPermissionFlags, "permissions">;
};

export type SidebarCommandItem = {
  label: string;
  url: string;
  search?: { create: "1" };
  icon?: typeof DashboardIcon;
  keywords?: string[];
};

export type SidebarCommandGroup = {
  heading: string;
  items: SidebarCommandItem[];
};

export type NavGroup = {
  /** Left out for the group at the top. */
  label?: string;
  items: NavItem[];
};

/** The side menu, grouped by what a person comes to do. */
export const navGroups: NavGroup[] = [
  {
    items: [
      { title: "Dashboard", url: "/app/dashboard", icon: DashboardIcon },
      { title: "Runs", url: "/app/runs", icon: PlayActionIcon },
      { title: "Approvals", url: "/app/approvals", icon: CheckCircleIcon },
    ],
  },
  {
    label: "Build",
    items: [
      { title: "Jobs", url: "/app/jobs", icon: BriefcaseIcon },
      { title: "Pipelines", url: "/app/pipelines", icon: PipelineIcon },
      { title: "Workflows", url: "/app/workflows", icon: WorkflowIcon },
      { title: "Schedules", url: "/app/schedules", icon: ClockIcon },
      { title: "Deployments", url: "/app/deployments", icon: DeploymentIcon },
    ],
  },
  {
    label: "Events",
    items: [
      { title: "Events", url: "/app/events", icon: LayersIcon },
      { title: "Event triggers", url: "/app/event-triggers", icon: ZapIcon },
      { title: "Waits", url: "/app/waits", icon: PauseActionIcon },
      { title: "Webhooks", url: "/app/webhooks", icon: WebhookIcon },
    ],
  },
  {
    label: "Monitor",
    items: [
      { title: "Analytics", url: "/app/analytics", icon: TrendingUpIcon },
      { title: "Dead letters", url: "/app/dlq", icon: AlertIcon },
      {
        title: "Log drains",
        url: "/app/log-drains",
        icon: FileTextIcon,
        requires: "canWriteLogDrains",
      },
      { title: "Usage", url: "/app/usage", icon: CoinsIcon },
    ],
  },
  {
    label: "Operate",
    items: [
      {
        title: "Workers",
        url: "/app/workers",
        icon: WorkerIcon,
        requires: "canReadWorkers",
      },
      {
        title: "Environments",
        url: "/app/environments",
        icon: GlobeIcon,
        requires: "canReadEnvironments",
      },
      {
        title: "Notifications",
        url: "/app/notifications",
        icon: NotificationIcon,
        requires: "canReadNotifications",
      },
      {
        title: "Audit log",
        url: "/app/audit-log",
        icon: AuditIcon,
        requires: "canReadAudit",
      },
    ],
  },
];

/** Opens from the logo and the command palette. */
const gettingStarted: NavItem = {
  title: "Getting started",
  url: "/app",
  icon: SparklesIcon,
};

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
      url: "/app/jobs",
      search: { create: "1" },
      icon: BriefcaseIcon,
      keywords: ["new", "create", "add"],
    });
  }

  if (scheduleResourcePermissions(permissions).canCreate) {
    items.push({
      label: "Create schedule",
      url: "/app/schedules",
      search: { create: "1" },
      icon: ClockIcon,
      keywords: ["new", "create", "add", "cron"],
    });
  }

  if (pipelineActions.canCreate) {
    items.push({
      label: "Create pipeline",
      url: "/app/pipelines",
      search: { create: "1" },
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
      heading: "Go to",
      items: visibleNav(
        [gettingStarted, ...navGroups.flatMap(({ items }) => items)],
        permissions
      ).map((item) => ({
        label: item.title,
        url: item.url,
        icon: item.icon,
        keywords: [item.title.toLowerCase()],
      })),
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
    groups.splice(1, 0, {
      heading: "Create",
      items: quickActions,
    });
  }

  return groups;
}

export function commandValue(item: SidebarCommandItem) {
  return item.keywords ? [item.label, ...item.keywords].join(" ") : item.label;
}
