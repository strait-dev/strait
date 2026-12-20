import { beforeEach, describe, expect, it, vi } from "vitest";

const { mockApiRequest, mockRequireProjectAccess } = vi.hoisted(() => ({
  mockApiRequest: vi.fn(),
  mockRequireProjectAccess: vi.fn(),
}));

vi.mock("@/lib/api-client.server", () => ({
  apiRequest: mockApiRequest,
}));

vi.mock("@/middlewares/require-access", () => ({
  requireProjectAccess: mockRequireProjectAccess,
}));

import { apiFailureMessage } from "@/lib/api-error-status";
import { projectPermissions, requireProjectMembership } from "../project-role";

const refusal = (status: number) =>
  new Error(apiFailureMessage("GET", "/v2/x", status, "refused"));

beforeEach(() => {
  mockApiRequest.mockReset();
  mockRequireProjectAccess.mockReset();
  mockRequireProjectAccess.mockResolvedValue(undefined);
});

describe("requireProjectMembership", () => {
  it("asks the API in the project that the person wants to open", async () => {
    mockApiRequest.mockResolvedValueOnce({ id: "project-2" });

    await requireProjectMembership("user-1", "project-2", "org-1");

    expect(mockRequireProjectAccess).toHaveBeenCalledWith(
      "user-1",
      "project-2",
      "org-1"
    );
    expect(mockApiRequest).toHaveBeenCalledWith(
      "GET",
      "/v2/projects/{project_id}",
      { path: { project_id: "project-2" }, projectId: "project-2" }
    );
  });

  it.each([403, 404])("refuses a person the API answers %i", async (status) => {
    mockApiRequest.mockRejectedValueOnce(refusal(status));

    await expect(
      requireProjectMembership("user-1", "project-1", "org-1")
    ).rejects.toThrow("Forbidden");
  });

  it("does not ask the API for a project outside the organization", async () => {
    mockRequireProjectAccess.mockRejectedValueOnce(new Error("Forbidden"));

    await expect(
      requireProjectMembership("user-1", "project-1", "org-1")
    ).rejects.toThrow("Forbidden");
    expect(mockApiRequest).not.toHaveBeenCalled();
  });

  it("does not let a person in when the API fails", async () => {
    mockApiRequest.mockRejectedValueOnce(refusal(503));

    await expect(
      requireProjectMembership("user-1", "project-1", "org-1")
    ).rejects.toThrow("503");
  });
});

describe("projectPermissions", () => {
  it("are what the API tells the person about themselves in the project", async () => {
    mockApiRequest.mockResolvedValueOnce({
      user_id: "user-1",
      role: { id: "role-1", name: "operator" },
      permissions: ["jobs:read", "runs:write"],
    });

    await expect(projectPermissions("project-1")).resolves.toEqual([
      "jobs:read",
      "runs:write",
    ]);
    expect(mockApiRequest.mock.calls).toEqual([
      ["GET", "/v2/me", { projectId: "project-1" }],
    ]);
  });

  it("are none for a person the API refuses", async () => {
    mockApiRequest.mockRejectedValueOnce(refusal(403));

    await expect(projectPermissions("project-1")).resolves.toEqual([]);
  });

  it("are an error, and not an answer, when the API fails", async () => {
    mockApiRequest.mockRejectedValueOnce(refusal(500));

    await expect(projectPermissions("project-1")).rejects.toThrow("500");
  });
});
