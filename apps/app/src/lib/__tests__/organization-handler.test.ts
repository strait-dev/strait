import { beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  context: {
    user: {
      id: "user-1",
      email: "member@example.com",
      name: "Member",
    },
  } as {
    user: { id: string; email: string; name: string };
  },
  query: vi.fn(),
  kvGet: vi.fn(),
  kvGetDelete: vi.fn(),
  kvSet: vi.fn(),
  kvSetIfAbsent: vi.fn(),
  sendEmail: vi.fn(),
  deleteBackendProjects: vi.fn(),
  getFullOrganization: vi.fn(),
  deleteOrganization: vi.fn(),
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

vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => new Request("http://app.test/"),
  getRequestHeaders: () => new Headers(),
}));

vi.mock("@/lib/auth.server", () => ({
  getAuth: async () => ({
    api: {
      getFullOrganization: mocks.getFullOrganization,
      deleteOrganization: mocks.deleteOrganization,
      getSession: async () => null,
    },
  }),
  getAuthPool: () => ({ query: mocks.query }),
}));

vi.mock("@/lib/kv.server", () => ({
  kvGet: mocks.kvGet,
  kvGetDelete: mocks.kvGetDelete,
  kvSet: mocks.kvSet,
  kvSetIfAbsent: mocks.kvSetIfAbsent,
}));

vi.mock("@/lib/resend.server", () => ({
  sendEmail: mocks.sendEmail,
}));

vi.mock("@/lib/delete-backend-projects.server", () => ({
  deleteBackendProjects: mocks.deleteBackendProjects,
}));

import {
  deleteLastOrganizationWithTokenServerFn,
  deleteOrganizationWithTokenServerFn,
  requestOrganizationDeletionServerFn,
  resendOrganizationDeletionCodeServerFn,
  verifyOrganizationDeletionServerFn,
} from "../organization-handler";

beforeEach(() => {
  vi.clearAllMocks();
  mocks.context = {
    user: {
      id: "user-1",
      email: "member@example.com",
      name: "Member",
    },
  };
  mocks.query.mockImplementation((sql: string) => {
    if (sql.includes('FROM member WHERE "userId"')) {
      return { rows: [{ role: "member" }], rowCount: 1 };
    }
    return { rows: [], rowCount: 0 };
  });
  mocks.getFullOrganization.mockResolvedValue({
    id: "org-1",
    name: "Acme",
    members: [],
  });
});

describe("organization deletion authorization", () => {
  const org = "org-1";

  it("refuses deletion requests from organization members before cooldown or email", async () => {
    await expect(
      requestOrganizationDeletionServerFn({
        data: { organizationId: org },
      } as never)
    ).rejects.toThrow("Forbidden");

    expect(mocks.kvGet).not.toHaveBeenCalled();
    expect(mocks.kvSetIfAbsent).not.toHaveBeenCalled();
    expect(mocks.sendEmail).not.toHaveBeenCalled();
  });

  it("refuses resend requests from organization admins", async () => {
    mocks.query.mockResolvedValue({ rows: [{ role: "admin" }], rowCount: 1 });

    await expect(
      resendOrganizationDeletionCodeServerFn({
        data: { organizationId: org },
      } as never)
    ).rejects.toThrow("Forbidden");

    expect(mocks.kvGet).not.toHaveBeenCalled();
    expect(mocks.sendEmail).not.toHaveBeenCalled();
  });

  it("refuses code verification from non-owners", async () => {
    await expect(
      verifyOrganizationDeletionServerFn({
        data: {
          organizationId: org,
          verificationCode: "123456",
          operation: "delete",
        },
      } as never)
    ).rejects.toThrow("Forbidden");

    expect(mocks.kvGetDelete).not.toHaveBeenCalled();
  });

  it("refuses switch deletion from non-owners before deleting backend projects", async () => {
    await expect(
      deleteOrganizationWithTokenServerFn({
        data: {
          organizationId: org,
          verificationToken: "token",
          nextOrganizationId: "org-2",
        },
      } as never)
    ).rejects.toThrow("Forbidden");

    expect(mocks.kvGetDelete).not.toHaveBeenCalled();
    expect(mocks.deleteBackendProjects).not.toHaveBeenCalled();
    expect(mocks.deleteOrganization).not.toHaveBeenCalled();
  });

  it("refuses last organization deletion from non-owners before deleting backend projects", async () => {
    await expect(
      deleteLastOrganizationWithTokenServerFn({
        data: { organizationId: org, verificationToken: "token" },
      } as never)
    ).rejects.toThrow("Forbidden");

    expect(mocks.kvGetDelete).not.toHaveBeenCalled();
    expect(mocks.deleteBackendProjects).not.toHaveBeenCalled();
    expect(mocks.deleteOrganization).not.toHaveBeenCalled();
  });
});
