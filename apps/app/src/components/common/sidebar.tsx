import { HugeiconsIcon } from "@hugeicons/react";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarSearchButton,
  SidebarSeparator,
  useSidebar,
} from "@setluca/ui/components/sidebar";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { Link, useRouterState } from "@tanstack/react-router";
import { Suspense, useState } from "react";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import type { Session } from "@/routes/__root";
import OrganizationDropdownMenu from "../organization/organization-dropdown-menu";
import ProjectSwitcher from "../project/project-switcher";
import { BrandMark } from "./brand-logo";
import { CommandMenu } from "./command-menu";
import { NavIndicator } from "./nav-indicator";
import { type NavItem, navGroups, visibleNav } from "./sidebar-commands";

type Props = {
  session: NonNullable<Session>;
};

const AppSidebar = ({ session }: Props) => {
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const { setOpenMobile } = useSidebar();
  const [commandOpen, setCommandOpen] = useState(false);
  const openCommands = () => setCommandOpen(true);

  const pathname = useRouterState({
    select: (s) => s.location.pathname,
  });

  // What a person may open arrives after the page, and a name with nothing under it says nothing.
  const groups = navGroups.flatMap(({ label, items }) => {
    const visible = visibleNav(items, permissions);
    return visible.length > 0 ? [{ label, items: visible }] : [];
  });

  /** The item of the page, or of a page under it. */
  const isActive = (item: NavItem) =>
    pathname === item.url || pathname.startsWith(`${item.url}/`);

  return (
    <>
      <Sidebar collapsible="offcanvas">
        <SidebarHeader className="h-14 flex-row items-center gap-1">
          <Link
            aria-label="Getting started"
            className="flex size-9 shrink-0 items-center justify-center rounded-lg text-foreground focus-visible:outline-focus"
            onClick={() => setOpenMobile(false)}
            to="/app"
          >
            <BrandMark className="size-5" />
          </Link>
          <div className="min-w-0 flex-1">
            <ProjectSwitcher user={session.user} />
          </div>
        </SidebarHeader>
        <SidebarSeparator className="mx-0" />

        <div className="px-2 pt-3 pb-1">
          <SidebarSearchButton
            className="h-8 text-label"
            onTrigger={openCommands}
            placeholder="Search…"
          />
        </div>

        <SidebarContent>
          <nav
            aria-label="Main"
            className="group/nav relative flex flex-col pb-3"
          >
            <NavIndicator pathname={pathname} />
            {groups.map(({ label, items }) => (
              <SidebarGroup className="py-1" key={label ?? "main"}>
                {label ? (
                  <SidebarGroupLabel className="h-7 text-muted-foreground/80">
                    {label}
                  </SidebarGroupLabel>
                ) : null}
                <SidebarMenu className="gap-px">
                  {items.map((item) => (
                    <SidebarMenuItem key={item.url}>
                      <SidebarMenuButton
                        active={isActive(item)}
                        className="h-7 data-active:font-medium group-data-[indicator]/nav:data-active:bg-transparent"
                        onClick={() => setOpenMobile(false)}
                        render={<Link to={item.url} />}
                        size="sm"
                        tooltip={item.title}
                      >
                        <HugeiconsIcon icon={item.icon} />
                        <span>{item.title}</span>
                      </SidebarMenuButton>
                    </SidebarMenuItem>
                  ))}
                </SidebarMenu>
              </SidebarGroup>
            ))}
          </nav>
        </SidebarContent>

        <SidebarSeparator className="mx-0" />
        <SidebarFooter>
          <Suspense
            fallback={
              <div className="flex h-10 items-center gap-2 px-2">
                <Skeleton className="size-6 rounded-md" />
                <Skeleton className="h-3.5 w-28" />
              </div>
            }
          >
            <OrganizationDropdownMenu session={session} user={session.user} />
          </Suspense>
        </SidebarFooter>
      </Sidebar>
      <CommandMenu
        onOpenChange={setCommandOpen}
        open={commandOpen}
        user={session.user}
      />
    </>
  );
};

export default AppSidebar;
