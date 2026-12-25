import { HugeiconsIcon } from "@hugeicons/react";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@setluca/ui/components/dropdown-menu";
import { SidebarMenuButton } from "@setluca/ui/components/sidebar";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { useState } from "react";
import type { Project } from "@/hooks/api/types";
import { projectsQueryOptions } from "@/hooks/api/use-projects";
import { useOrganizationRole } from "@/hooks/auth/use-permissions";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { PlusIcon, SettingsOutlineIcon, UnfoldMoreIcon } from "@/lib/icons";
import type { AuthUser } from "@/routes/__root";
import CreateProjectDialog from "./create-project-dialog";
import { useSwitchProject } from "./use-switch-project";

type Props = {
  user: AuthUser;
};

const ProjectSwitcher = ({ user }: Props) => {
  const [createOpen, setCreateOpen] = useState(false);
  const [dropdownOpen, setDropdownOpen] = useState(false);
  const isHydrated = useIsHydrated();
  const { isSwitching, switchProject } = useSwitchProject();

  const organizationId = user.defaultOrganizationId ?? "";
  const [localActiveProject, setLocalActiveProject] = useState(() => ({
    baseProjectId: user.activeProjectId,
    projectId: user.activeProjectId,
  }));
  const activeProjectId =
    localActiveProject.baseProjectId === user.activeProjectId
      ? localActiveProject.projectId
      : user.activeProjectId;
  const { role, isAdmin: canCreateProject } = useOrganizationRole(
    organizationId,
    user.id
  );

  const { data: projects } = useQuery({
    ...projectsQueryOptions(organizationId),
    enabled: !!organizationId,
  });

  const activeProject = projects?.find((p) => p.id === activeProjectId);

  const handleSwitch = async (project: Project) => {
    setDropdownOpen(false);
    if (project.id === activeProjectId || isSwitching) {
      return;
    }

    const previousLocalActiveProject = localActiveProject;
    setLocalActiveProject({
      baseProjectId: user.activeProjectId,
      projectId: project.id,
    });
    try {
      await switchProject(project);
    } catch {
      setLocalActiveProject(previousLocalActiveProject);
    }
  };

  const handleCreated = (project: Project) => {
    setLocalActiveProject({
      baseProjectId: user.activeProjectId,
      projectId: project.id,
    });
  };

  if (!organizationId) {
    return null;
  }

  if (!projects || projects.length === 0) {
    return (
      <>
        <SidebarMenuButton
          className="w-full"
          disabled={!(isHydrated && canCreateProject)}
          onClick={() => setCreateOpen(true)}
        >
          <HugeiconsIcon icon={PlusIcon} />
          <span>
            {role && !canCreateProject ? "No projects yet" : "Create a project"}
          </span>
        </SidebarMenuButton>
        <CreateProjectDialog
          onCreated={handleCreated}
          onOpenChange={setCreateOpen}
          open={createOpen}
          organizationId={organizationId}
        />
      </>
    );
  }

  return (
    <>
      <DropdownMenu onOpenChange={setDropdownOpen} open={dropdownOpen}>
        <DropdownMenuTrigger
          render={
            <SidebarMenuButton
              className="w-full text-foreground data-popup-open:bg-sidebar-accent"
              disabled={!isHydrated}
            />
          }
        >
          <span className="min-w-0 flex-1 truncate font-medium">
            {activeProject?.name ?? "Select project"}
          </span>
          <HugeiconsIcon
            aria-hidden="true"
            className="text-muted-foreground"
            icon={UnfoldMoreIcon}
          />
        </DropdownMenuTrigger>
        <DropdownMenuContent
          align="start"
          className="min-w-56 max-w-72"
          sideOffset={4}
        >
          {projects.map((project) => (
            <DropdownMenuCheckboxItem
              checked={project.id === activeProjectId}
              disabled={isSwitching}
              key={project.id}
              onClick={(event) => {
                event.preventDefault();
                handleSwitch(project);
              }}
            >
              {project.name}
            </DropdownMenuCheckboxItem>
          ))}
          <DropdownMenuSeparator />
          {activeProject ? (
            <DropdownMenuItem
              render={
                <Link
                  params={{ projectId: activeProject.id }}
                  to="/app/projects/$projectId/settings"
                />
              }
            >
              <HugeiconsIcon className="size-4" icon={SettingsOutlineIcon} />
              Project settings
            </DropdownMenuItem>
          ) : null}
          {canCreateProject && (
            <DropdownMenuItem
              onClick={() => {
                setDropdownOpen(false);
                setCreateOpen(true);
              }}
            >
              <HugeiconsIcon className="size-4" icon={PlusIcon} />
              New project
            </DropdownMenuItem>
          )}
        </DropdownMenuContent>
      </DropdownMenu>

      {canCreateProject && (
        <CreateProjectDialog
          onCreated={handleCreated}
          onOpenChange={setCreateOpen}
          open={createOpen}
          organizationId={organizationId}
        />
      )}
    </>
  );
};

export default ProjectSwitcher;
