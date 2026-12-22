import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import type { ComponentProps, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { GettingStarted } from "@/components/common/getting-started";
import NoProjectState from "@/components/common/no-project-state";
import ProjectSwitcher from "@/components/project/project-switcher";
import { projectsQueryOptions } from "@/hooks/api/use-projects";
import { membersQueryOptions } from "@/hooks/auth/use-member";
import { readsOrganizationUsage } from "@/lib/organization-usage";
import type { AuthUser } from "@/routes/__root";
import { Route as UsageRoute } from "@/routes/app/usage/index";

vi.mock("@/lib/auth.server", () => ({ getAuth: vi.fn() }));
vi.mock("@/lib/effect-api.server", () => ({
  apiEffect: vi.fn(),
  runWithSentryReport: vi.fn(),
}));
vi.mock("@setluca/ui/components/sidebar", () => ({
  SidebarMenuButton: (props: ComponentProps<"button">) => <button {...props} />,
}));
vi.mock("@/components/project/create-project-dialog", () => ({
  default: () => null,
}));

const ORGANIZATION = "organization-1";
const WHOM_TO_ASK = /Ask an owner or admin/;
const user = {
  id: "person-1",
  defaultOrganizationId: ORGANIZATION,
} as AuthUser;

let queryClient: QueryClient;
beforeEach(() => {
  queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 60_000 } },
  });
});
afterEach(cleanup);

/** Puts the person in the organization, next to its owner. */
const withRole = (role: string | null) => {
  const members = [
    { userId: "someone-else", role: "owner" },
    ...(role ? [{ userId: user.id, role }] : []),
  ];
  queryClient.setQueryData(
    membersQueryOptions({ organizationId: ORGANIZATION }).queryKey,
    members as never
  );
};

const show = (children: ReactNode) =>
  render(
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );

const createButton = () =>
  screen.queryByRole("button", { name: "Create project" });

describe("the role of a person in the organization", () => {
  describe.each([
    ["the empty state", NoProjectState],
    ["the first steps", GettingStarted],
  ])("creating a project from %s", (_name, Component) => {
    it.each(["owner", "admin"])("is offered to an %s", (role) => {
      withRole(role);
      show(<Component user={user} />);
      expect(createButton()).not.toBeNull();
    });

    it("is not offered to a member, who is told whom to ask", () => {
      withRole("member");
      show(<Component user={user} />);
      expect(createButton()).toBeNull();
      expect(screen.getByText(WHOM_TO_ASK)).not.toBeNull();
    });

    it("is not offered to a person outside the organization", () => {
      withRole(null);
      show(<Component user={user} />);
      expect(createButton()).toBeNull();
    });
  });

  it.each([
    ["admin", true],
    ["member", false],
  ])("as %s gets the create action of the switcher: %s", (role, offered) => {
    withRole(role);
    queryClient.setQueryData(projectsQueryOptions(ORGANIZATION).queryKey, []);
    show(<ProjectSwitcher user={user} />);
    const action = screen.getByRole<HTMLButtonElement>("button");
    expect(action.disabled).toBe(!offered);
    expect(action.textContent).toBe(
      offered ? "Create a project" : "No projects yet"
    );
  });

  it.each([
    ["owner", true],
    ["member", false],
  ])("as %s makes the usage page call the API: %s", async (role, calls) => {
    withRole(role);
    const load = vi
      .spyOn(queryClient, "ensureQueryData")
      .mockImplementation(({ queryKey }) =>
        Promise.resolve(queryClient.getQueryData(queryKey))
      );
    const loader = UsageRoute.options.loader as (input: {
      context: unknown;
    }) => Promise<unknown>;
    await expect(
      loader({ context: { queryClient, session: { user } } })
    ).resolves.toMatchObject({ canReadUsage: calls });
    const usageCalls = load.mock.calls.filter(
      ([{ queryKey }]) => queryKey[0] === "usage"
    );
    expect(usageCalls.length > 0).toBe(calls);
  });

  it.each([
    ["owner", true],
    ["admin", true],
    ["member", false],
    [null, false],
  ])("as %s reads the usage of the organization: %s", async (role, reads) => {
    withRole(role);
    await expect(
      readsOrganizationUsage({ queryClient, session: { user } } as never)
    ).resolves.toBe(reads);
  });

  it("reads no usage without an organization", async () => {
    withRole("owner");
    await expect(
      readsOrganizationUsage({
        queryClient,
        session: { user: { ...user, defaultOrganizationId: null } },
      } as never)
    ).resolves.toBe(false);
  });
});
