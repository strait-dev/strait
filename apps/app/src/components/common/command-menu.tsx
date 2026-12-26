import { HugeiconsIcon } from "@hugeicons/react";
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from "@setluca/ui/components/command";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@setluca/ui/components/dialog";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { useTheme } from "next-themes";
import { type ReactNode, useState } from "react";
import { TARGET_PAGES } from "@/components/runs/run-target";
import { projectsQueryOptions } from "@/hooks/api/use-projects";
import { useTargets } from "@/hooks/api/use-targets";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import {
  ArrowUpRightIcon,
  BriefcaseIcon,
  type DashboardIcon,
  LayersIcon,
  MoonIcon,
  PipelineIcon,
  PlayActionIcon,
  SunIcon,
  WorkflowIcon,
} from "@/lib/icons";
import { DOCS_URL } from "@/lib/project-links";
import { RUN_KINDS } from "@/lib/status";
import type { AuthUser } from "@/routes/__root";
import { useSwitchProject } from "../project/use-switch-project";
import { buildSidebarCommandGroups, commandValue } from "./sidebar-commands";

type Props = {
  onOpenChange: (open: boolean) => void;
  open: boolean;
  user: AuthUser;
};

const KIND_HEADINGS = {
  job: "Jobs",
  pipeline: "Pipelines",
  workflow: "Workflows",
} as const;
const KIND_ICONS = {
  job: BriefcaseIcon,
  pipeline: PipelineIcon,
  workflow: WorkflowIcon,
} as const;

const RUN_ID = /^run_[0-9a-z]{26}$/;

/** Goes to a page, a run or another project from the keyboard. */
export function CommandMenu({ onOpenChange, open, user }: Props) {
  return (
    <Dialog onOpenChange={onOpenChange} open={open}>
      {/* People open this many times a day, so it is there at once and only fades as it closes. */}
      <DialogContent
        className="top-[18%] translate-y-0 overflow-hidden rounded-xl! p-0 data-open:animate-none! sm:max-w-xl"
        overlayClassName="data-open:animate-none!"
        showCloseButton={false}
      >
        <DialogHeader className="sr-only">
          <DialogTitle>Command palette</DialogTitle>
          <DialogDescription>
            Go to a page, a job, a pipeline or a workflow, open a run by its id,
            or switch project.
          </DialogDescription>
        </DialogHeader>
        <Commands onDone={() => onOpenChange(false)} user={user} />
      </DialogContent>
    </Dialog>
  );
}

function Commands({ onDone, user }: { onDone: () => void; user: AuthUser }) {
  const [query, setQuery] = useState("");
  const navigate = useNavigate();
  const { resolvedTheme, setTheme } = useTheme();
  const { permissions } = useProjectPermissions(user.activeProjectId);
  const { switchProject } = useSwitchProject();
  const organizationId = user.defaultOrganizationId ?? "";
  const { data: projects } = useQuery(projectsQueryOptions(organizationId));

  const groups = buildSidebarCommandGroups(
    permissions,
    organizationId ? `/app/org/${organizationId}` : "/app/settings"
  );
  const otherProjects =
    projects?.filter(({ id }) => id !== user.activeProjectId) ?? [];
  const targets = useTargets(RUN_KINDS);
  const runId = query.trim().toLowerCase();
  const nextTheme = resolvedTheme === "dark" ? "light" : "dark";

  const run = (action: () => unknown) => () => {
    onDone();
    action();
  };

  return (
    <Command>
      <CommandInput
        aria-label="Command search"
        onValueChange={setQuery}
        placeholder="Go to a page, a job, a pipeline or a workflow"
        value={query}
      />
      <CommandList className="max-h-[min(26rem,55dvh)]">
        <CommandEmpty>
          Nothing matches. Try the name of a page or a job, or a whole run id.
        </CommandEmpty>
        {RUN_ID.test(runId) ? (
          <CommandGroup heading="Run">
            <Row
              icon={PlayActionIcon}
              onSelect={run(() =>
                navigate({ params: { id: runId }, to: "/app/runs/$id" })
              )}
              value={runId}
            >
              Open run <span className="type-id">{runId.slice(-8)}</span>
            </Row>
          </CommandGroup>
        ) : null}
        {groups.map((group) => (
          <CommandGroup heading={group.heading} key={group.heading}>
            {group.items.map((item) => (
              <Row
                icon={item.icon}
                key={item.label}
                onSelect={run(() =>
                  navigate({ search: item.search, to: item.url })
                )}
                value={commandValue(item)}
              >
                {item.label}
              </Row>
            ))}
          </CommandGroup>
        ))}
        {/* Many names would bury the pages, so they come once a person types. */}
        {query.trim().length > 1
          ? RUN_KINDS.filter((kind) => targets[kind].length > 0).map((kind) => (
              <CommandGroup heading={KIND_HEADINGS[kind]} key={kind}>
                {targets[kind].map(({ id, name }) => (
                  <Row
                    icon={KIND_ICONS[kind]}
                    key={id}
                    onSelect={run(() =>
                      navigate({ params: { id }, to: TARGET_PAGES[kind] })
                    )}
                    value={`${name} ${id}`}
                  >
                    {name}
                  </Row>
                ))}
              </CommandGroup>
            ))
          : null}
        {otherProjects.length > 0 ? (
          <CommandGroup heading="Switch project">
            {otherProjects.map((project) => (
              <Row
                icon={LayersIcon}
                key={project.id}
                onSelect={run(() =>
                  // The toast of the switch already says that it failed.
                  switchProject(project).catch(() => undefined)
                )}
                value={`switch project ${project.name} ${project.id}`}
              >
                {project.name}
              </Row>
            ))}
          </CommandGroup>
        ) : null}
        <CommandGroup heading="More">
          <Row
            icon={nextTheme === "light" ? SunIcon : MoonIcon}
            onSelect={run(() => setTheme(nextTheme))}
            value="theme dark light appearance"
          >
            {`Use the ${nextTheme} theme`}
          </Row>
          <Row
            icon={ArrowUpRightIcon}
            onSelect={run(() =>
              window.open(DOCS_URL, "_blank", "noopener,noreferrer")
            )}
            value="documentation docs help guides"
          >
            Documentation
          </Row>
        </CommandGroup>
      </CommandList>
    </Command>
  );
}

function Row({
  children,
  icon,
  onSelect,
  value,
}: {
  children: ReactNode;
  icon?: typeof DashboardIcon;
  onSelect: () => void;
  value: string;
}) {
  return (
    <CommandItem className="h-9" onSelect={onSelect} value={value}>
      {icon ? (
        <HugeiconsIcon
          aria-hidden="true"
          className="size-4 text-muted-foreground"
          icon={icon}
        />
      ) : null}
      <span className="min-w-0 truncate">{children}</span>
    </CommandItem>
  );
}
