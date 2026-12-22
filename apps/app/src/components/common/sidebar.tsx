import { HugeiconsIcon } from "@hugeicons/react";
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandShortcut,
} from "@setluca/ui/components/command";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@setluca/ui/components/dialog";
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
} from "@setluca/ui/components/sidebar";
import { Link, useNavigate, useRouterState } from "@tanstack/react-router";
import { Suspense, useState } from "react";
import { useProjectPermissions } from "@/hooks/auth/use-project-permissions";
import { HelpCircleIcon } from "@/lib/icons";
import { DOCS_URL } from "@/lib/project-links";
import type { Session } from "@/routes/__root";
import OrganizationDropdownMenu from "../organization/organization-dropdown-menu";
import ProjectSwitcher from "../project/project-switcher";
import { BrandLogo } from "./brand-logo";
import {
  buildSidebarCommandGroups,
  commandValue,
  type NavItem,
  navGroups,
  type SidebarCommandItem,
  visibleNav,
} from "./sidebar-commands";

type Props = {
  session: NonNullable<Session>;
};

const AppSidebar = ({ session }: Props) => {
  const navigate = useNavigate();
  const { permissions } = useProjectPermissions(session.user.activeProjectId);
  const [commandOpen, setCommandOpen] = useState(false);

  const pathname = useRouterState({
    select: (s) => s.location.pathname,
  });
  const orgSettingsRoute = session.user.defaultOrganizationId
    ? `/app/org/${session.user.defaultOrganizationId}`
    : "/app/settings";

  const commandGroups = buildSidebarCommandGroups(
    permissions,
    orgSettingsRoute
  );

  const runCommand = (item: SidebarCommandItem) => {
    if (item.href) {
      globalThis.location.assign(item.href);
      return;
    }
    if (item.url) {
      navigate({ to: item.url });
    }
  };

  /** The item of the page, or of a page under it. */
  const isActive = (item: NavItem) =>
    pathname === item.url || pathname.startsWith(`${item.url}/`);

  return (
    <Sidebar collapsible="offcanvas">
      <SidebarHeader className="h-16">
        <div className="flex h-full w-full items-center px-2">
          <Link to="/app">
            <BrandLogo />
          </Link>
        </div>
      </SidebarHeader>
      <SidebarSeparator className="mx-0" />

      <SidebarContent className="pt-2">
        <SidebarGroup>
          <SidebarMenu>
            <SidebarMenuItem>
              <ProjectSwitcher user={session.user} />
            </SidebarMenuItem>
          </SidebarMenu>
        </SidebarGroup>

        <SidebarGroup>
          <SidebarSearchButton
            onTrigger={() => setCommandOpen(true)}
            placeholder="Search..."
          />
          <Dialog onOpenChange={setCommandOpen} open={commandOpen}>
            <DialogContent
              className="top-1/3 translate-y-0 overflow-hidden rounded-lg! p-0"
              showCloseButton={false}
            >
              <DialogHeader className="sr-only">
                <DialogTitle>Command palette</DialogTitle>
                <DialogDescription>
                  Search for a command to run...
                </DialogDescription>
              </DialogHeader>
              <Command>
                <CommandInput
                  aria-label="Command search"
                  cmdk-input=""
                  placeholder="Search..."
                />
                <CommandList>
                  <CommandEmpty>No results found.</CommandEmpty>
                  {commandGroups.map((group) => (
                    <CommandGroup heading={group.heading} key={group.heading}>
                      {group.items.map((item) => (
                        <CommandItem
                          key={item.label}
                          onSelect={() => {
                            runCommand(item);
                            setCommandOpen(false);
                          }}
                          value={commandValue(item)}
                        >
                          {item.icon ? (
                            <HugeiconsIcon icon={item.icon} size={16} />
                          ) : null}
                          <span>{item.label}</span>
                          {item.shortcut ? (
                            <CommandShortcut>{item.shortcut}</CommandShortcut>
                          ) : null}
                        </CommandItem>
                      ))}
                    </CommandGroup>
                  ))}
                </CommandList>
              </Command>
            </DialogContent>
          </Dialog>
        </SidebarGroup>

        {navGroups.map(({ label, items }) => (
          <SidebarGroup key={label ?? "main"}>
            {label ? <SidebarGroupLabel>{label}</SidebarGroupLabel> : null}
            <SidebarMenu>
              {visibleNav(items, permissions).map((item) => (
                <SidebarMenuItem key={item.url}>
                  <SidebarMenuButton
                    active={isActive(item)}
                    render={<Link reloadDocument to={item.url} />}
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
      </SidebarContent>

      <SidebarSeparator className="mx-0" />
      <SidebarFooter className="flex flex-col">
        <SidebarMenu>
          <SidebarMenuItem>
            <SidebarMenuButton
              render={(props) => (
                <a
                  {...props}
                  href={DOCS_URL}
                  rel="noopener noreferrer"
                  target="_blank"
                >
                  {props.children}
                </a>
              )}
              tooltip="Documentation"
            >
              <HugeiconsIcon icon={HelpCircleIcon} />
              <span>Documentation</span>
            </SidebarMenuButton>
          </SidebarMenuItem>
        </SidebarMenu>
        <Suspense
          fallback={
            <SidebarMenuButton className="w-full" size="lg">
              <div className="grid flex-1 text-left text-sm leading-tight">
                <span className="truncate font-normal">Loading...</span>
              </div>
            </SidebarMenuButton>
          }
        >
          <OrganizationDropdownMenu session={session} user={session.user} />
        </Suspense>
      </SidebarFooter>
    </Sidebar>
  );
};

export default AppSidebar;
