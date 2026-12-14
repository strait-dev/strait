import { beforeEach, describe, expect, it, vi } from "vitest";

const {
  mockApiRequest,
  mockRequireActiveProjectAccess,
  mockRequireProjectAccess,
} = vi.hoisted(() => ({
  mockApiRequest: vi.fn(),
  mockRequireActiveProjectAccess: vi.fn(),
  mockRequireProjectAccess: vi.fn(),
}));

vi.mock("@/lib/api-client.server", () => ({
  apiPath: (
    strings: TemplateStringsArray,
    ...segments: Array<string | number>
  ) =>
    strings.reduce(
      (path, part, index) => path + part + (segments[index] ?? ""),
      ""
    ),
  apiRequest: mockApiRequest,
}));

vi.mock("@/middlewares/require-access", () => ({
  requireActiveProjectAccess: mockRequireActiveProjectAccess,
  requireProjectAccess: mockRequireProjectAccess,
}));

import {
  requireActiveProjectScope,
  requireProjectMembership,
  requireProjectScope,
} from "../require-project-scope";

describe("requireActiveProjectScope", () => {
  beforeEach(() => {
    mockApiRequest.mockReset();
    mockRequireActiveProjectAccess.mockReset();
    mockRequireProjectAccess.mockReset();
    mockRequireActiveProjectAccess.mockResolvedValue("project-1");
    mockRequireProjectAccess.mockResolvedValue(undefined);
  });

  it("allows access when the user's project role includes the required scope", async () => {
    mockApiRequest
      .mockResolvedValueOnce({
        data: [{ user_id: "user-1", role_id: "role-1" }],
        has_more: false,
      })
      .mockResolvedValueOnce({
        role: { permissions: ["jobs:read"] },
        lineage: [],
      });

    await expect(
      requireActiveProjectScope({ user: { id: "user-1" } }, "jobs:read")
    ).resolves.toBe("project-1");
    expect(mockApiRequest).toHaveBeenNthCalledWith(1, "/v1/members", {
      params: { limit: 100 },
      projectId: "project-1",
    });
    expect(mockApiRequest).toHaveBeenNthCalledWith(2, "/v1/roles/role-1", {
      params: { include_lineage: true },
      projectId: "project-1",
    });
  });

  it("allows access when an inherited role includes the required scope", async () => {
    mockApiRequest
      .mockResolvedValueOnce({
        data: [{ user_id: "user-1", role_id: "role-1" }],
        has_more: false,
      })
      .mockResolvedValueOnce({
        role: { permissions: ["jobs:write"] },
        lineage: [{ permissions: ["jobs:read"] }],
      });

    await expect(
      requireActiveProjectScope({ user: { id: "user-1" } }, "jobs:read")
    ).resolves.toBe("project-1");
  });

  it("allows access when the role has wildcard permissions", async () => {
    mockApiRequest
      .mockResolvedValueOnce({
        data: [{ user_id: "user-1", role_id: "role-1" }],
        has_more: false,
      })
      .mockResolvedValueOnce({
        role: { permissions: ["*"] },
        lineage: [],
      });

    await expect(
      requireActiveProjectScope({ user: { id: "user-1" } }, "jobs:read")
    ).resolves.toBe("project-1");
  });

  it("rejects access when the user has no project member role", async () => {
    mockApiRequest.mockResolvedValueOnce({
      data: [{ user_id: "other-user", role_id: "role-1" }],
      has_more: false,
    });

    await expect(
      requireActiveProjectScope({ user: { id: "user-1" } }, "jobs:read")
    ).rejects.toThrow("Forbidden");
    expect(mockApiRequest).toHaveBeenCalledTimes(1);
  });

  it("rejects access when the project role lacks the required scope", async () => {
    mockApiRequest
      .mockResolvedValueOnce({
        data: [{ user_id: "user-1", role_id: "role-1" }],
        has_more: false,
      })
      .mockResolvedValueOnce({
        role: { permissions: ["jobs:write"] },
        lineage: [],
      });

    await expect(
      requireActiveProjectScope({ user: { id: "user-1" } }, "jobs:read")
    ).rejects.toThrow("Forbidden");
  });

  it("continues through member pages until it finds the user's role", async () => {
    mockApiRequest
      .mockResolvedValueOnce({
        data: [{ user_id: "other-user", role_id: "role-1" }],
        has_more: true,
        next_cursor: "cursor-2",
      })
      .mockResolvedValueOnce({
        data: [{ user_id: "user-1", role_id: "role-2" }],
        has_more: false,
      })
      .mockResolvedValueOnce({
        role: { permissions: ["jobs:read"] },
        lineage: [],
      });

    await expect(
      requireActiveProjectScope({ user: { id: "user-1" } }, "jobs:read")
    ).resolves.toBe("project-1");
    expect(mockApiRequest).toHaveBeenNthCalledWith(1, "/v1/members", {
      params: { limit: 100 },
      projectId: "project-1",
    });
    expect(mockApiRequest).toHaveBeenNthCalledWith(2, "/v1/members", {
      params: { limit: 100, cursor: "cursor-2" },
      projectId: "project-1",
    });
    expect(mockApiRequest).toHaveBeenNthCalledWith(3, "/v1/roles/role-2", {
      params: { include_lineage: true },
      projectId: "project-1",
    });
  });
});

describe("explicit project scope checks", () => {
  beforeEach(() => {
    mockApiRequest.mockReset();
    mockRequireProjectAccess.mockReset();
    mockRequireProjectAccess.mockResolvedValue(undefined);
  });

  it("requires the role scope for an explicit project", async () => {
    mockApiRequest
      .mockResolvedValueOnce({
        data: [{ user_id: "user-1", role_id: "role-1" }],
        has_more: false,
      })
      .mockResolvedValueOnce({
        role: { permissions: ["projects:manage"] },
        lineage: [],
      });

    await expect(
      requireProjectScope("user-1", "project-1", "org-1", "projects:manage")
    ).resolves.toBe("project-1");
    expect(mockRequireProjectAccess).toHaveBeenCalledWith(
      "user-1",
      "project-1",
      "org-1"
    );
  });

  it("rejects an organization owner without a project role", async () => {
    mockApiRequest.mockResolvedValueOnce({ data: [], has_more: false });

    await expect(
      requireProjectMembership("user-1", "project-1", "org-1")
    ).rejects.toThrow("Forbidden");
  });

  it("accepts a project member for switching the active project", async () => {
    mockApiRequest.mockResolvedValueOnce({
      data: [{ user_id: "user-1", role_id: "role-1" }],
      has_more: false,
    });

    await expect(
      requireProjectMembership("user-1", "project-1", "org-1")
    ).resolves.toEqual({ user_id: "user-1", role_id: "role-1" });
  });
});
