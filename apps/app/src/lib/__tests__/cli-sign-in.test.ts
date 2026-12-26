// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  readCliSignInTarget,
  requireShownProject,
} from "@/lib/cli-sign-in.server";

const mocks = vi.hoisted(() => ({ query: vi.fn() }));
vi.mock("@/lib/auth.server", () => ({
  getAuthPool: () => ({ query: mocks.query }),
}));

const context = {
  user: { id: "user-1" },
  activeOrganizationId: "org-1",
  activeProjectId: "project-1",
};
const found = (row: Record<string, string>) => ({ rows: [row], rowCount: 1 });
const nothing = { rows: [], rowCount: 0 };

beforeEach(() => {
  mocks.query.mockReset();
});

describe("the project of a CLI sign-in", () => {
  it("has the names of the project and the organization", async () => {
    mocks.query
      .mockResolvedValueOnce(found({}))
      .mockResolvedValueOnce(found({}))
      .mockResolvedValueOnce(
        found({ project_name: "Payments", organization_name: "Acme" })
      );
    expect(await readCliSignInTarget(context)).toEqual({
      projectId: "project-1",
      projectName: "Payments",
      organizationName: "Acme",
    });
  });

  it("is none when the person has no project open", async () => {
    expect(
      await readCliSignInTarget({ ...context, activeProjectId: undefined })
    ).toBeNull();
    expect(mocks.query).not.toHaveBeenCalled();
  });

  it("is not told to a person outside the organization", async () => {
    mocks.query.mockResolvedValueOnce(nothing);
    await expect(readCliSignInTarget(context)).rejects.toThrow("Forbidden");
    expect(mocks.query).toHaveBeenCalledOnce();
  });

  it("is the one that the page named, or the approval stops", async () => {
    mocks.query.mockResolvedValue(found({}));
    expect(await requireShownProject(context, "project-1")).toBe("project-1");
    await expect(requireShownProject(context, "project-2")).rejects.toThrow(
      "You opened another project"
    );
  });
});
