import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  createProjectServerFn,
  setActiveProjectServerFn,
} from "../project-handler";

const mocks = vi.hoisted(() => ({
  context: {
    user: { id: "user-1" },
    activeOrganizationId: "org-1",
  } as Record<string, unknown>,
  query: vi.fn(),
  requireOrgAccess: vi.fn(),
  requireProjectMembership: vi.fn(),
  getOrganizationRole: vi.fn(),
  ensureProjectAdminRole: vi.fn(),
  apiEffect: vi.fn(),
}));

vi.mock("@tanstack/react-start", async (original) => ({
  ...(await original<typeof import("@tanstack/react-start")>()),
  createServerFn: () => {
    const builder = {
      inputValidator: () => builder,
      middleware: () => builder,
      handler:
        (
          run: (args: { context: unknown; data: unknown }) => Promise<unknown>
        ) =>
        async (args?: { data?: unknown }) =>
          await run({ context: mocks.context, data: args?.data ?? {} }),
    };
    return builder;
  },
}));

vi.mock("@/lib/auth.server", () => ({
  getAuthPool: () => ({ query: mocks.query }),
}));

vi.mock("@/lib/effect-api.server", () => ({
  apiEffect: mocks.apiEffect,
  runWithSentryReport: (value: unknown) => Promise.resolve(value),
}));

vi.mock("@/lib/project-roles.server", () => ({
  ensureProjectAdminRole: mocks.ensureProjectAdminRole,
  userHasProjectMembership: vi.fn(),
}));

vi.mock("@/middlewares/require-access", () => ({
  getOrganizationRole: mocks.getOrganizationRole,
  requireOrgAccess: mocks.requireOrgAccess,
}));

vi.mock("@/middlewares/require-project-scope", () => ({
  requireProjectMembership: mocks.requireProjectMembership,
}));

beforeEach(() => {
  vi.clearAllMocks();
  mocks.context = {
    user: { id: "user-1" },
    activeOrganizationId: "org-1",
  };
  mocks.query.mockResolvedValue({
    rows: [
      {
        id: "project-1",
        organization_id: "org-1",
        name: "Project",
        slug: "project",
        description: "",
        created_by: "user-1",
      },
    ],
    rowCount: 1,
  });
  mocks.apiEffect.mockReturnValue({ id: "project-1", slug: "project" });
  mocks.ensureProjectAdminRole.mockResolvedValue(undefined);
  mocks.requireProjectMembership.mockResolvedValue({
    user_id: "user-1",
    role_id: "role-admin",
  });
});

describe("project handler authorization", () => {
  it("refuses project creation to plain organization members", async () => {
    mocks.getOrganizationRole.mockResolvedValue("member");

    await expect(
      createProjectServerFn({
        data: { organizationId: "org-1", name: "Project" },
      } as never)
    ).rejects.toThrow("Forbidden");
    expect(mocks.apiEffect).not.toHaveBeenCalled();
  });

  it("bootstraps an admin project role for an organization admin creator", async () => {
    mocks.getOrganizationRole.mockResolvedValue("admin");

    await createProjectServerFn({
      data: { organizationId: "org-1", name: "Project" },
    } as never);

    expect(mocks.ensureProjectAdminRole).toHaveBeenCalledWith({
      projectId: "project-1",
      userId: "user-1",
      orgRole: "admin",
    });
  });

  it("requires project membership before switching the active project", async () => {
    mocks.requireProjectMembership.mockRejectedValue(new Error("Forbidden"));

    await expect(
      setActiveProjectServerFn({
        data: { projectId: "project-1" },
      } as never)
    ).rejects.toThrow("Forbidden");
    expect(mocks.query).not.toHaveBeenCalled();
  });

  it("sets the active project after membership succeeds", async () => {
    await setActiveProjectServerFn({
      data: { projectId: "project-1" },
    } as never);

    expect(mocks.requireProjectMembership).toHaveBeenCalledWith(
      "user-1",
      "project-1",
      "org-1"
    );
    expect(mocks.query).toHaveBeenCalledWith(
      expect.stringContaining('UPDATE "user" SET "activeProjectId"'),
      ["project-1", "user-1"]
    );
  });
});
