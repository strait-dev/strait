// @vitest-environment node
/**
 * Other apps that a person lets into their account, through the routes of
 * Better Auth with the settings of the dashboard, over a database in memory.
 */
import { createHash } from "node:crypto";
import { oauthProvider } from "@better-auth/oauth-provider";
import { memoryAdapter } from "better-auth/adapters/memory";
import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { safeRedirectPath } from "@/lib/auth-search-schema";
import { listAppConsents, revokeAppConsent } from "@/lib/oauth-apps.server";

const { db } = vi.hoisted(() => ({
  db: {} as Record<string, Record<string, unknown>[]>,
}));

const BASE_URL = "http://localhost:5173";
const CALLBACK = "https://app.example/cb";
const PASSWORD = "a-long-password-1";
const VERIFIER = "v".repeat(64);
const TABLES = [
  "user",
  "session",
  "account",
  "verification",
  "organization",
  "member",
  "invitation",
  "passkey",
  "twoFactor",
  "jwks",
  "oauthClient",
  "oauthAccessToken",
  "oauthRefreshToken",
  "oauthConsent",
  "oauthResource",
  "oauthClientResource",
  "oauthClientAssertion",
];

vi.mock("pg", () => ({
  Pool: class {
    query = () => Promise.resolve({ rows: [], rowCount: 0 });
    connect = () =>
      Promise.resolve({
        query: this.query,
        release: () => undefined,
        on: () => undefined,
        removeListener: () => undefined,
      });
    end = vi.fn();
    on = vi.fn();
  },
}));
vi.mock("better-auth", async (original) => {
  const actual = await original<typeof import("better-auth")>();
  return {
    ...actual,
    betterAuth: (options: Parameters<typeof actual.betterAuth>[0]) =>
      actual.betterAuth({
        ...options,
        database: memoryAdapter(db),
        logger: { disabled: true },
      }),
  };
});
vi.mock("@/lib/resend.server", () => ({ sendEmail: vi.fn() }));
vi.mock("@/lib/sentry", () => ({ captureException: vi.fn() }));

vi.stubEnv("AUTH_DATABASE_URL", "postgresql://test:test@localhost/test");
vi.stubEnv("BETTER_AUTH_URL", BASE_URL);
vi.stubEnv("BETTER_AUTH_SECRET", "test-secret-at-least-32-chars-long");
vi.stubEnv("INTERNAL_SECRET", "internal-secret");
vi.stubEnv("STRAIT_API_URL", "http://strait.test");
vi.stubEnv("OAUTH_APPS_ENABLED", "true");

/** A fresh module reads OAUTH_APPS_ENABLED again. */
const getAuth = async () => (await import("@/lib/auth.server")).getAuth();

const send = async (path: string, init: RequestInit = {}) =>
  (await getAuth()).handler(
    new Request(`${BASE_URL}/api/auth${path}`, {
      ...init,
      headers: { origin: BASE_URL, ...init.headers },
    })
  );

const post = (path: string, body: unknown, cookie = "") =>
  send(path, {
    method: "POST",
    headers: { "content-type": "application/json", cookie },
    body: JSON.stringify(body),
  });

const cookieOf = (response: Response) =>
  response.headers
    .getSetCookie()
    .map((cookie) => cookie.split(";")[0])
    .join("; ");

const signIn = async (id: string) => {
  const response = await post("/sign-in/email", {
    email: `${id}@example.com`,
    password: PASSWORD,
  });
  expect(response.status).toBe(200);
  return cookieOf(response);
};

const addUser = async (id: string) => {
  const { password } = await (await getAuth()).$context;
  const now = { createdAt: new Date(), updatedAt: new Date() };
  db.user?.push({
    id,
    email: `${id}@example.com`,
    name: id,
    emailVerified: true,
    ...now,
  });
  db.account?.push({
    id: `account-${id}`,
    accountId: id,
    providerId: "credential",
    userId: id,
    password: await password.hash(PASSWORD),
    ...now,
  });
};

const addApp = (clientId: string, owner: string) =>
  db.oauthClient?.push({
    id: `row-${clientId}`,
    clientId,
    name: clientId,
    userId: owner,
    disabled: false,
    public: true,
    tokenEndpointAuthMethod: "none",
    applicationType: "web",
    redirectUris: [CALLBACK],
    grantTypes: ["authorization_code", "refresh_token"],
    responseTypes: ["code"],
    scopes: ["openid", "profile", "email", "offline_access"],
    createdAt: new Date(),
    updatedAt: new Date(),
  });

/** The query that an app sends a person to. */
const request = (clientId: string, scope: string) =>
  new URLSearchParams({
    response_type: "code",
    client_id: clientId,
    redirect_uri: CALLBACK,
    scope,
    state: "state-1",
    code_challenge: createHash("sha256").update(VERIFIER).digest("base64url"),
    code_challenge_method: "S256",
  }).toString();

/** Asks for access and says yes on the page. The answer is the code of the app. */
const authorize = async (
  cookie: string,
  clientId = "app-1",
  scope = "openid email offline_access"
) => {
  const asked = await send(`/oauth2/authorize?${request(clientId, scope)}`, {
    headers: { cookie },
  });
  const page = new URL(asked.headers.get("location") ?? "", BASE_URL);
  expect(page.pathname).toBe("/oauth/consent");
  const answer = await post(
    "/oauth2/consent",
    { accept: true, oauth_query: page.search.slice(1) },
    cookie
  );
  const { url } = (await answer.json()) as { url: string };
  return new URL(url).searchParams.get("code") ?? "";
};

type Tokens = { access_token: string; refresh_token: string };

const token = (body: Record<string, string>) =>
  send("/oauth2/token", {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ client_id: "app-1", ...body }),
  });
const redeem = (code: string, clientId = "app-1") =>
  token({
    grant_type: "authorization_code",
    client_id: clientId,
    code,
    redirect_uri: CALLBACK,
    code_verifier: VERIFIER,
  });
const refresh = (refreshToken: string, clientId = "app-1") =>
  token({
    grant_type: "refresh_token",
    client_id: clientId,
    refresh_token: refreshToken,
  });
const userinfo = (accessToken: string) =>
  send("/oauth2/userinfo", {
    headers: { authorization: `Bearer ${accessToken}` },
  });

const letIn = async (cookie: string, clientId = "app-1", scope?: string) => {
  const response = await redeem(
    await authorize(cookie, clientId, scope),
    clientId
  );
  expect(response.status).toBe(200);
  return (await response.json()) as Tokens;
};

/** The revoke of the settings page. */
const revoke = async (userId: string, clientId = "app-1") => {
  const consent = db.oauthConsent?.find(
    (row) => row.userId === userId && row.clientId === clientId
  );
  const { adapter } = await (await getAuth()).$context;
  await revokeAppConsent(adapter, userId, String(consent?.id));
};

beforeAll(async () => {
  await getAuth();
}, 30_000);

beforeEach(async () => {
  for (const table of TABLES) {
    db[table] = [];
  }
  vi.stubGlobal(
    "fetch",
    vi.fn(() => Promise.resolve(Response.json({})))
  );
  await addUser("person");
  await addUser("other");
  addApp("app-1", "other");
  addApp("app-2", "other");
});

describe("revoking an app", () => {
  it("ends its access token and refuses a refresh", async () => {
    const cookie = await signIn("person");
    const tokens = await letIn(cookie);
    expect((await userinfo(tokens.access_token)).status).toBe(200);

    await revoke("person");

    expect((await userinfo(tokens.access_token)).status).toBe(401);
    expect((await refresh(tokens.refresh_token)).status).toBe(400);
    expect(db.oauthAccessToken).toEqual([]);
    expect(db.oauthRefreshToken).toEqual([]);
  });

  it("ends a code that the app did not use yet", async () => {
    const cookie = await signIn("person");
    const code = await authorize(cookie);

    await revoke("person");

    const response = await redeem(code);
    expect(response.status).toBe(400);
    expect(db.oauthAccessToken).toEqual([]);
    expect(db.oauthRefreshToken).toEqual([]);
  });
});

describe("revoking an app, with apps on", () => {
  it("leaves the other apps and the other people", async () => {
    const mine = await letIn(await signIn("person"));
    const second = await letIn(await signIn("person"), "app-2");
    const theirs = await letIn(await signIn("other"));

    await revoke("person");

    expect((await userinfo(mine.access_token)).status).toBe(401);
    expect((await userinfo(second.access_token)).status).toBe(200);
    expect((await userinfo(theirs.access_token)).status).toBe(200);
    expect((await refresh(theirs.refresh_token)).status).toBe(200);
    expect((await refresh(second.refresh_token, "app-2")).status).toBe(200);
  });

  it("is refused for the consent of another person", async () => {
    await letIn(await signIn("other"));
    const consent = db.oauthConsent?.[0];
    const { adapter } = await (await getAuth()).$context;

    await expect(
      revokeAppConsent(adapter, "person", String(consent?.id))
    ).rejects.toThrow("Authorized app not found");
    expect(db.oauthConsent).toHaveLength(1);
    expect(db.oauthRefreshToken).toHaveLength(1);
  });

  // A refresh that was running while the consent ended must not leave tokens.
  it("refuses tokens made after the consent ended, and ends them", async () => {
    const tokens = await letIn(await signIn("person"));
    db.oauthConsent = [];

    const response = await refresh(tokens.refresh_token);
    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({ error: "invalid_grant" });
    expect(db.oauthAccessToken).toEqual([]);
    expect(db.oauthRefreshToken).toEqual([]);
  });

  it("cannot go around the dashboard to end only the consent", async () => {
    const cookie = await signIn("person");
    await letIn(cookie);
    const response = await post(
      "/oauth2/delete-consent",
      { id: db.oauthConsent?.[0]?.id },
      cookie
    );
    expect(response.status).toBe(404);
    expect(db.oauthConsent).toHaveLength(1);
  });

  it("lists the apps of the person with their names", async () => {
    await letIn(await signIn("person"));
    await letIn(await signIn("other"), "app-2");
    const { adapter } = await (await getAuth()).$context;

    const apps = await listAppConsents(adapter, "person");
    expect(apps.map(({ clientName, scopes }) => [clientName, scopes])).toEqual([
      ["app-1", ["openid", "email", "offline_access"]],
    ]);
  });
});

describe("a person who is not signed in", () => {
  it("is sent to the consent page, which keeps the signed query through the sign-in", async () => {
    const response = await send(
      `/oauth2/authorize?${request("app-1", "openid")}`
    );
    const page = new URL(response.headers.get("location") ?? "", BASE_URL);
    expect(page.pathname).toBe("/oauth/consent");
    expect(page.searchParams.get("sig")).toBeTruthy();
    const back = `${page.pathname}${page.search}`;
    expect(safeRedirectPath(back)).toBe(back);

    // The sign-in answers with the same address, so the signature still holds.
    const signedIn = await post("/sign-in/email", {
      email: "person@example.com",
      password: PASSWORD,
      callbackURL: back,
    });
    expect(((await signedIn.json()) as { url: string }).url).toBe(back);
  });
});

describe("with apps off, the default", () => {
  let offAuth: Awaited<ReturnType<typeof getAuth>>;
  const sendOff = (path: string, init: RequestInit = {}) =>
    offAuth.handler(
      new Request(`${BASE_URL}/api/auth${path}`, {
        ...init,
        headers: { origin: BASE_URL, ...init.headers },
      })
    );

  beforeAll(async () => {
    vi.stubEnv("OAUTH_APPS_ENABLED", "");
    vi.resetModules();
    offAuth = await getAuth();
  }, 30_000);

  afterAll(() => {
    vi.stubEnv("OAUTH_APPS_ENABLED", "true");
    vi.resetModules();
  });

  const paths = Object.values(
    oauthProvider({ loginPage: "/l", consentPage: "/c" }).endpoints
  )
    .map(({ path }) => path.replaceAll(/:\w+/g, "x"))
    .filter((path) => path.startsWith("/"));

  it("has no route of the provider", () => {
    expect(paths).toEqual(
      expect.arrayContaining([
        "/oauth2/authorize",
        "/oauth2/consent",
        "/oauth2/token",
        "/oauth2/register",
        "/oauth2/create-client",
        "/oauth2/userinfo",
      ])
    );
  });

  it.each([
    "GET",
    "POST",
  ])("answers each route of the provider as an unknown one: %s", async (method) => {
    const answer = async (path: string) => {
      const response = await sendOff(path, {
        method,
        headers: { "content-type": "application/json" },
        body: method === "POST" ? "{}" : undefined,
      });
      return [response.status, await response.text()];
    };
    const unknown = await answer("/no-such-route");
    expect(unknown[0]).toBe(404);
    for (const path of paths) {
      expect([path, ...(await answer(path))]).toEqual([path, ...unknown]);
    }
  });

  it("registers no app for a person who is signed in", async () => {
    const response = await sendOff("/oauth2/create-client", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: await signInOff("person"),
      },
      body: JSON.stringify({ redirect_uris: [CALLBACK] }),
    });
    expect(response.status).toBe(404);
    expect(db.oauthClient).toHaveLength(2);
  });

  it("gives the server no call of the provider", () => {
    const api = offAuth.api as Record<string, unknown>;
    for (const name of [
      "oauth2Authorize",
      "oauth2Consent",
      "oauth2Token",
      "registerOAuthClient",
      "getOAuthConsents",
    ]) {
      expect(api[name], name).toBeUndefined();
    }
  });

  it("keeps the sign-in and the key set of the session tokens", async () => {
    expect(await signInOff("person")).toContain("session_token");
    const { handler } = await import("@/lib/auth-handler.server");
    const preflight = (path: string) =>
      handler(new Request(`${BASE_URL}${path}`, { method: "OPTIONS" }));
    expect((await preflight("/api/auth/jwks")).status).toBe(204);
    expect((await preflight("/api/auth/oauth2/token")).status).toBe(404);
  });

  it("still lets a person end an access that an app got before", async () => {
    db.oauthConsent?.push({
      id: "consent-1",
      clientId: "app-1",
      userId: "person",
      scopes: ["openid"],
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    db.oauthRefreshToken?.push({
      id: "refresh-1",
      token: "stored",
      clientId: "app-1",
      userId: "person",
      scopes: ["openid"],
      createdAt: new Date(),
      expiresAt: new Date(Date.now() + 60_000),
    });
    const { adapter } = await offAuth.$context;

    expect(await listAppConsents(adapter, "person")).toHaveLength(1);
    await revokeAppConsent(adapter, "person", "consent-1");
    expect(db.oauthConsent).toEqual([]);
    expect(db.oauthRefreshToken).toEqual([]);
  });

  it("shows no consent request", async () => {
    const { readConsentRequest } = await import("@/lib/oauth-consent.server");
    expect(await readConsentRequest(request("app-1", "openid"))).toBeNull();
  });

  async function signInOff(id: string) {
    const response = await sendOff("/sign-in/email", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ email: `${id}@example.com`, password: PASSWORD }),
    });
    expect(response.status).toBe(200);
    return cookieOf(response);
  }
});

describe("the authorized apps of Settings", () => {
  const consent = {
    id: "c",
    clientId: "a",
    clientName: "A",
    scopes: "openid",
    createdAt: "",
  };

  it("are shown while apps are on, or while the person can still revoke one", async () => {
    const { showAuthorizedApps } = await import(
      "@/hooks/api/use-oauth-consents"
    );
    expect(showAuthorizedApps(undefined)).toBe(false);
    expect(showAuthorizedApps({ enabled: false, consents: [] })).toBe(false);
    expect(showAuthorizedApps({ enabled: false, consents: [consent] })).toBe(
      true
    );
    expect(showAuthorizedApps({ enabled: true, consents: [] })).toBe(true);
  });
});
