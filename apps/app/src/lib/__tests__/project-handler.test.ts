import { beforeEach, describe, expect, it, vi } from "vitest";
import { publicId } from "@/lib/public-id";
import {
  createProjectServerFn,
  listProjectsServerFn,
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
  apiEffect: vi.fn(),
}));

vi.mock("@tanstack/react-start", async (original) => ({
  ...(await original<typeof import("@tanstack/react-start")>()),
  createServerFn: () => {
    const builder = {
      validator: () => builder,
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

vi.mock("@/middlewares/require-access", () => ({
  getOrganizationRole: mocks.getOrganizationRole,
  requireOrgAccess: mocks.requireOrgAccess,
}));

vi.mock("@/middlewares/project-role", () => ({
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
  mocks.requireProjectMembership.mockResolvedValue(undefined);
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

  it("creates the project as the person and gives them no role itself", async () => {
    mocks.getOrganizationRole.mockResolvedValue("admin");

    await createProjectServerFn({
      data: { organizationId: "org-1", name: "Project" },
    } as never);

    expect(mocks.apiEffect.mock.calls).toEqual([
      [
        "POST",
        "/v2/projects",
        { body: { organization_id: "org-1", name: "Project" } },
      ],
    ]);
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

  it("lists and stores a project by its prefixed id", async () => {
    const uuid = "0190c7b2-0000-7000-8000-00000000beef";
    mocks.query.mockResolvedValue({ rows: [{ id: uuid }], rowCount: 1 });

    const projects = await listProjectsServerFn({
      data: { organizationId: "org-1" },
    } as never);
    expect(projects.map(({ id }) => id)).toEqual([publicId("prj", uuid)]);

    await setActiveProjectServerFn({ data: { projectId: uuid } } as never);
    expect(mocks.query).toHaveBeenLastCalledWith(
      expect.stringContaining('UPDATE "user" SET "activeProjectId"'),
      [publicId("prj", uuid), "user-1"]
    );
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
