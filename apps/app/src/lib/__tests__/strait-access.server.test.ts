// @vitest-environment node
import {
  exportPKCS8,
  exportSPKI,
  generateKeyPair,
  importSPKI,
  jwtVerify,
} from "jose";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("pg", () => ({
  Pool: class MockPool {
    query = vi.fn().mockResolvedValue({ rows: [], rowCount: 0 });
    connect = vi.fn();
    end = vi.fn();
    on = vi.fn();
  },
}));

vi.mock("@/lib/resend.server", () => ({
  getResend: () => ({ emails: { send: vi.fn() } }),
  getFromEmail: () => "noreply@example.com",
}));

vi.stubEnv("AUTH_DATABASE_URL", "postgresql://test:test@localhost/test");
vi.stubEnv("BETTER_AUTH_URL", "https://dashboard.test");
vi.stubEnv("BETTER_AUTH_SECRET", "test-secret-at-least-32-chars-long");

const fetchMock = vi.fn();

const poolOf = (rows: { userId: string; role: string }[]) =>
  ({ query: vi.fn().mockResolvedValue({ rows }) }) as never;

const sent = () =>
  fetchMock.mock.calls.map(([url, init]) => ({
    request: `${init.method} ${url}`,
    body: init.body ? JSON.parse(init.body) : undefined,
  }));

beforeEach(() => {
  fetchMock.mockReset();
  fetchMock.mockResolvedValue(new Response(null, { status: 204 }));
  vi.stubGlobal("fetch", fetchMock);
  vi.stubEnv("INTERNAL_SECRET", "internal-secret");
  vi.stubEnv("STRAIT_API_URL", "http://strait.test");
  vi.stubEnv("SESSION_AUDIENCE", "strait-session");
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("membership calls", () => {
  it("name no project, which the Strait API would check against the organization", async () => {
    const { syncOrganizationMembers, removeOrganizationMember } = await import(
      "@/lib/strait-access.server"
    );

    await syncOrganizationMembers(
      poolOf([{ userId: "user-a", role: "owner" }]),
      "org-1"
    );
    await removeOrganizationMember("org-1", "user-b");

    expect(fetchMock).toHaveBeenCalledTimes(2);
    for (const [, init] of fetchMock.mock.calls) {
      expect(Object.keys(init.headers)).not.toContain("X-Project-Id");
    }
  });
});

describe("session cookie", () => {
  it("ACC-062 is HttpOnly, Secure, and SameSite=Lax on an https origin", {
    timeout: 15_000,
  }, async () => {
    const { getAuth } = await import("@/lib/auth.server");
    const context = await (await getAuth()).$context;
    const cookie = context.authCookies.sessionToken;

    expect(cookie.name.startsWith("__Secure-")).toBe(true);
    expect(cookie.attributes).toMatchObject({
      httpOnly: true,
      secure: true,
      sameSite: "lax",
      path: "/",
    });
  });
});

describe("ending a session", () => {
  it("ACC-061 tells Strait before the session row is deleted", async () => {
    const { getAuth } = await import("@/lib/auth.server");
    const before = (await getAuth()).options.databaseHooks.session.delete
      .before;

    await before({ id: "session-1" } as never);

    expect(sent()).toEqual([
      {
        request: "POST http://strait.test/v1/sessions/revocations",
        body: { session_ids: ["session-1"] },
      },
    ]);
  });

  it("keeps the session when Strait cannot be told", async () => {
    fetchMock.mockResolvedValue(new Response(null, { status: 503 }));
    const { revokeSessions } = await import("@/lib/strait-access.server");

    await expect(revokeSessions(["session-1"])).rejects.toThrow("503");
  });

  it("sends nothing when session tokens are off", async () => {
    vi.stubEnv("SESSION_AUDIENCE", "");
    const { revokeSessions } = await import("@/lib/strait-access.server");

    await revokeSessions(["session-1"]);

    expect(fetchMock).not.toHaveBeenCalled();
  });
});

describe("organization membership", () => {
  it("sends the whole member list", async () => {
    const { syncOrganizationMembers } = await import(
      "@/lib/strait-access.server"
    );

    await syncOrganizationMembers(
      poolOf([
        { userId: "user-a", role: "owner" },
        { userId: "user-b", role: "member" },
      ]),
      "org-1"
    );

    expect(sent()).toEqual([
      {
        request: "PUT http://strait.test/v1/organizations/org-1/members",
        body: {
          members: [
            { user_id: "user-a", role: "owner" },
            { user_id: "user-b", role: "member" },
          ],
        },
      },
    ]);
  });

  it("removes a leaving member first, but never the only owner", async () => {
    const { removeLeavingMember } = await import("@/lib/strait-access.server");
    const pool = poolOf([
      { userId: "user-a", role: "owner" },
      { userId: "user-b", role: "member" },
    ]);

    await removeLeavingMember(pool, "org-1", "user-a");
    expect(fetchMock).not.toHaveBeenCalled();

    await removeLeavingMember(pool, "org-1", "user-b");
    expect(sent()).toEqual([
      {
        request:
          "DELETE http://strait.test/v1/organizations/org-1/members/user-b",
        body: undefined,
      },
    ]);
  });
});

describe("session token", () => {
  it("carries what the Strait API checks and lives five minutes", async () => {
    const { privateKey, publicKey } = await generateKeyPair("RS256", {
      extractable: true,
    });
    vi.stubEnv("OIDC_PRIVATE_KEY_PEM", await exportPKCS8(privateKey));
    vi.stubEnv("SESSION_ISSUER", "https://dashboard.test");
    const { issueSessionToken } = await import("@/lib/strait-access.server");

    const token = await issueSessionToken({
      session: { id: "session-1" },
      user: {
        id: "user-1",
        email: "person@example.com",
        activeProjectId: "project-1",
      },
    });

    const { payload, protectedHeader } = await jwtVerify(
      token as string,
      await importSPKI(await exportSPKI(publicKey), "RS256"),
      { issuer: "https://dashboard.test", audience: "strait-session" }
    );
    expect(protectedHeader.kid).toBeTruthy();
    expect(payload).toMatchObject({
      sub: "user-1",
      sid: "session-1",
      token_use: "session",
      project_id: "project-1",
    });
    expect((payload.exp as number) - (payload.iat as number)).toBe(300);
  });
});
