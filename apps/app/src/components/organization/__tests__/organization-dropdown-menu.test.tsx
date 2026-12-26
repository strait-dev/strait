import { SidebarProvider } from "@setluca/ui/components/sidebar";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AuthUser, Session } from "@/routes/__root";
import OrganizationDropdownMenu from "../organization-dropdown-menu";

const setOrganization = vi.hoisted(() => vi.fn(async () => undefined));
const setProject = vi.hoisted(() => vi.fn(async () => undefined));

const ACME = /Acme/;
const organizations = [
  { id: "org_1", name: "Acme", slug: "acme" },
  { id: "org_2", name: "Globex", slug: "globex" },
];

vi.mock("@/hooks/auth/use-organization", () => ({
  useOrganizations: () => ({ data: { page: organizations } }),
  useOrganization: () => ({ data: organizations[0] }),
  useSetDefaultOrganization: () => ({
    mutateAsync: setOrganization,
    isPending: false,
  }),
}));
vi.mock("@/hooks/api/use-projects", () => ({
  projectsQueryOptions: (id: string) => ({
    queryKey: ["projects", id],
    queryFn: () => [{ id: `project_of_${id}` }],
  }),
  useSetActiveProject: () => ({ mutateAsync: setProject }),
}));
vi.mock("@tanstack/react-router", () => ({
  useNavigate: () => vi.fn(),
  useRouter: () => ({ invalidate: vi.fn() }),
}));
vi.mock("../create-organization-dialog", () => ({
  default: ({ open }: { open: boolean }) =>
    open ? <p>create dialog</p> : null,
}));

const user = { id: "user_1", defaultOrganizationId: "org_1" } as AuthUser;

const openMenu = async () => {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <SidebarProvider>
        <OrganizationDropdownMenu session={{ user } as Session} user={user} />
      </SidebarProvider>
    </QueryClientProvider>
  );
  fireEvent.click(screen.getByRole("button", { name: ACME }));
  await screen.findByRole("menu");
};

describe("OrganizationDropdownMenu", () => {
  beforeEach(() => {
    vi.stubGlobal(
      "matchMedia",
      vi.fn(() => ({
        matches: false,
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
      }))
    );
  });
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    setOrganization.mockClear();
    setProject.mockClear();
  });

  it("switches to the chosen organization and to its first project", async () => {
    await openMenu();
    fireEvent.click(screen.getByRole("menuitemcheckbox", { name: "Globex" }));

    await waitFor(() =>
      expect(setProject).toHaveBeenCalledWith({
        projectId: "project_of_org_2",
      })
    );
    expect(setOrganization).toHaveBeenCalledWith({ id: "org_2" });
  });

  it("opens the dialog that creates an organization", async () => {
    await openMenu();
    fireEvent.click(
      screen.getByRole("menuitem", { name: "Create new organization" })
    );

    expect(await screen.findByText("create dialog")).toBeTruthy();
  });
});
