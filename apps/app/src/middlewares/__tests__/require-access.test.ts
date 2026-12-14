import { beforeEach, describe, expect, it, vi } from "vitest";

const { mockQuery, mockProjectRoleHasScope } = vi.hoisted(() => ({
  mockQuery: vi.fn(),
  mockProjectRoleHasScope: vi.fn(),
}));
vi.mock("@/lib/auth.server", () => ({
  getAuthPool: () => ({ query: mockQuery }),
}));
vi.mock("@/middlewares/project-role", () => ({
  projectRoleHasScope: mockProjectRoleHasScope,
}));

import {
  getOrganizationRole,
  requireActiveOrgAccess,
  requireActiveOrgAdmin,
  requireActiveProjectAccess,
  requireActiveProjectAdmin,
  requireOrgAccess,
  requireOrgAdmin,
  requireOrgOwner,
  requireProjectAccess,
  requireProjectAdmin,
} from "../require-access";

describe("requireOrgAccess", () => {
  beforeEach(() => {
    mockQuery.mockReset();
  });

  it("passes when member row exists", async () => {
    mockQuery.mockResolvedValue({ rowCount: 1 });
    await expect(requireOrgAccess("user-1", "org-1")).resolves.toBeUndefined();
  });

  it("throws Forbidden when user is not a member", async () => {
    mockQuery.mockResolvedValue({ rowCount: 0 });
    await expect(requireOrgAccess("user-1", "org-1")).rejects.toThrow(
      "Forbidden"
    );
  });

  it("throws Forbidden when organizationId is empty", async () => {
    await expect(requireOrgAccess("user-1", "")).rejects.toThrow("Forbidden");
  });

  it("throws Forbidden when userId is empty", async () => {
    await expect(requireOrgAccess("", "org-1")).rejects.toThrow("Forbidden");
  });

  it("handles database errors gracefully", async () => {
    mockQuery.mockRejectedValue(new Error("connection refused"));
    await expect(requireOrgAccess("user-1", "org-1")).rejects.toThrow(
      "connection refused"
    );
  });
});

describe("requireProjectAccess", () => {
  beforeEach(() => {
    mockQuery.mockReset();
  });

  it("passes when project belongs to user's org", async () => {
    // First call: member check, second call: project check
    mockQuery
      .mockResolvedValueOnce({ rowCount: 1 })
      .mockResolvedValueOnce({ rowCount: 1 });
    await expect(
      requireProjectAccess("user-1", "proj-1", "org-1")
    ).resolves.toBeUndefined();
  });

  it("throws when project belongs to different org", async () => {
    // Member check passes, project check fails
    mockQuery
      .mockResolvedValueOnce({ rowCount: 1 })
      .mockResolvedValueOnce({ rowCount: 0 });
    await expect(
      requireProjectAccess("user-1", "proj-1", "org-1")
    ).rejects.toThrow("Forbidden");
  });

  it("throws when user is not a member of the org", async () => {
    mockQuery.mockResolvedValueOnce({ rowCount: 0 });
    await expect(
      requireProjectAccess("user-1", "proj-1", "org-1")
    ).rejects.toThrow("Forbidden");
  });

  it("throws when project does not exist", async () => {
    mockQuery
      .mockResolvedValueOnce({ rowCount: 1 })
      .mockResolvedValueOnce({ rowCount: 0 });
    await expect(
      requireProjectAccess("user-1", "proj-nonexistent", "org-1")
    ).rejects.toThrow("Forbidden");
  });

  it("throws when activeOrganizationId is empty", async () => {
    await expect(requireProjectAccess("user-1", "proj-1", "")).rejects.toThrow(
      "Forbidden"
    );
  });

  it("throws when projectId is empty", async () => {
    await expect(requireProjectAccess("user-1", "", "org-1")).rejects.toThrow(
      "Forbidden"
    );
  });

  it("throws when activeOrganizationId is undefined", async () => {
    await expect(
      requireProjectAccess("user-1", "proj-1", undefined)
    ).rejects.toThrow("Forbidden");
  });

  it("handles database errors gracefully", async () => {
    mockQuery.mockRejectedValue(new Error("connection refused"));
    await expect(
      requireProjectAccess("user-1", "proj-1", "org-1")
    ).rejects.toThrow("connection refused");
  });
});

describe("role-gated access helpers", () => {
  beforeEach(() => {
    mockQuery.mockReset();
    mockProjectRoleHasScope.mockReset();
  });

  it("rejects comma-separated stored roles", async () => {
    mockQuery.mockResolvedValue({ rows: [{ role: "admin,owner" }] });

    await expect(getOrganizationRole("user-1", "org-1")).resolves.toBe(null);
  });

  it("allows admins for admin-gated organization operations", async () => {
    mockQuery.mockResolvedValue({ rows: [{ role: "admin" }] });

    await expect(requireOrgAdmin("user-1", "org-1")).resolves.toBeUndefined();
  });

  it("rejects members for admin-gated organization operations", async () => {
    mockQuery.mockResolvedValue({ rows: [{ role: "member" }] });

    await expect(requireOrgAdmin("user-1", "org-1")).rejects.toThrow(
      "Forbidden"
    );
  });

  it("requires owner for owner-gated operations", async () => {
    mockQuery.mockResolvedValue({ rows: [{ role: "admin" }] });

    await expect(requireOrgOwner("user-1", "org-1")).rejects.toThrow(
      "Forbidden"
    );
  });

  it("checks the project role grants projects:manage", async () => {
    mockQuery
      .mockResolvedValueOnce({ rowCount: 1 })
      .mockResolvedValueOnce({ rowCount: 1 });
    mockProjectRoleHasScope.mockResolvedValue(true);

    await expect(
      requireProjectAdmin("user-1", "project-1", "org-1")
    ).resolves.toBeUndefined();
    expect(mockProjectRoleHasScope).toHaveBeenCalledWith(
      "project-1",
      "user-1",
      "projects:manage"
    );
  });

  it("rejects an organization admin without projects:manage in the project", async () => {
    mockQuery
      .mockResolvedValueOnce({ rowCount: 1 })
      .mockResolvedValueOnce({ rowCount: 1 });
    mockProjectRoleHasScope.mockResolvedValue(false);

    await expect(
      requireProjectAdmin("user-1", "project-1", "org-1")
    ).rejects.toThrow("Forbidden");
  });

  it("rejects project admin access when the project is outside the org", async () => {
    mockQuery
      .mockResolvedValueOnce({ rowCount: 1 })
      .mockResolvedValueOnce({ rowCount: 0 });

    await expect(
      requireProjectAdmin("user-1", "project-1", "org-1")
    ).rejects.toThrow("Forbidden");
    expect(mockQuery).toHaveBeenCalledTimes(2);
    expect(mockProjectRoleHasScope).not.toHaveBeenCalled();
  });

  it("returns the active project after live membership checks", async () => {
    mockQuery.mockResolvedValue({ rowCount: 1 });

    await expect(
      requireActiveProjectAccess({
        user: { id: "user-1" },
        activeOrganizationId: "org-1",
        activeProjectId: "project-1",
      })
    ).resolves.toBe("project-1");
  });

  it("returns the active org after live membership checks", async () => {
    mockQuery.mockResolvedValue({ rowCount: 1 });

    await expect(
      requireActiveOrgAccess({
        user: { id: "user-1" },
        activeOrganizationId: "org-1",
      })
    ).resolves.toBe("org-1");
  });

  it("requires admin role for active org admin checks", async () => {
    mockQuery.mockResolvedValue({ rows: [{ role: "member" }] });

    await expect(
      requireActiveOrgAdmin({
        user: { id: "user-1" },
        activeOrganizationId: "org-1",
      })
    ).rejects.toThrow("Forbidden");
  });

  it("rejects active project admin checks when the session has no project", async () => {
    await expect(
      requireActiveProjectAdmin({
        user: { id: "user-1" },
        activeOrganizationId: "org-1",
      })
    ).rejects.toThrow("Forbidden");
    expect(mockQuery).not.toHaveBeenCalled();
  });
});
