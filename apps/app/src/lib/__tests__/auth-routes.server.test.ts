// @vitest-environment node
/**
 * The routes of Better Auth with the settings of the dashboard, over a database
 * in memory. A test calls them the way a browser does.
 */
import { memoryAdapter } from "better-auth/adapters/memory";
import { exportJWK, generateKeyPair, SignJWT } from "jose";
import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { publicId } from "@/lib/public-id";

type Row = Record<string, unknown>;

const { db } = vi.hoisted(() => ({
  db: {} as Record<string, Record<string, unknown>[]>,
}));
/** The calls that reached Strait. */
const strait: string[] = [];
/** What GitHub says about the person who signs in with it. */
const github = { email: "", verified: false };
let googleKeys: CryptoKeyPair;

const BASE_URL = "http://localhost:5173";
const ORGANIZATION = "org-1";
const PASSWORD = "a-long-password-1";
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
];

vi.mock("pg", () => {
  const query = (text: string, values: unknown[] = []) => {
    const userById = () => db.user?.find(({ id }) => id === values[0]);
    if (text.includes("clock_timestamp()")) {
      return { rows: [{ read_at: new Date().toISOString() }] };
    }
    if (text.startsWith('SELECT "userId", role FROM member')) {
      return {
        rows: (db.member ?? []).filter(
          ({ organizationId }) => organizationId === values[0]
        ),
      };
    }
    if (text.includes('"emailVerified" FROM "user"')) {
      return { rows: [userById()].filter(Boolean) };
    }
    return { rows: [], rowCount: 0 };
  };
  class MockPool {
    query = (text: string, values?: unknown[]) =>
      Promise.resolve(query(text, values));
    connect = () =>
      Promise.resolve({
        query: this.query,
        release: () => undefined,
        on: () => undefined,
        removeListener: () => undefined,
      });
    end = vi.fn();
    on = vi.fn();
  }
  return { Pool: MockPool };
});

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

const emails = vi.hoisted(() => [] as { to: string; text?: string }[]);
vi.mock("@/lib/resend.server", () => ({
  sendEmail: (email: { to: string }) => {
    emails.push(email);
    return Promise.resolve();
  },
}));
vi.mock("@/lib/sentry", () => ({ captureException: vi.fn() }));

vi.stubEnv("AUTH_DATABASE_URL", "postgresql://test:test@localhost/test");
vi.stubEnv("BETTER_AUTH_URL", BASE_URL);
vi.stubEnv("BETTER_AUTH_SECRET", "test-secret-at-least-32-chars-long");
vi.stubEnv("GOOGLE_CLIENT_ID", "google-client");
vi.stubEnv("GOOGLE_CLIENT_SECRET", "google-secret");
vi.stubEnv("GITHUB_CLIENT_ID", "github-client");
vi.stubEnv("GITHUB_CLIENT_SECRET", "github-secret");
vi.stubEnv("INTERNAL_SECRET", "internal-secret");
vi.stubEnv("STRAIT_API_URL", "http://strait.test");

const getAuth = async () => (await import("@/lib/auth.server")).getAuth();

const call = async (
  path: string,
  { body, cookie }: { body?: unknown; cookie?: string } = {}
) =>
  (await getAuth()).handler(
    new Request(`${BASE_URL}/api/auth${path}`, {
      method: body === undefined ? "GET" : "POST",
      headers: {
        origin: BASE_URL,
        ...(body === undefined ? {} : { "content-type": "application/json" }),
        ...(cookie ? { cookie } : {}),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    })
  );

const cookieOf = (response: Response) =>
  response.headers
    .getSetCookie()
    .map((cookie) => cookie.split(";")[0])
    .join("; ");

const addUser = async (id: string, row: Row = {}) => {
  const { password } = await (await getAuth()).$context;
  db.user?.push({
    id,
    email: `${id}@example.com`,
    name: id,
    emailVerified: true,
    createdAt: new Date(),
    updatedAt: new Date(),
    ...row,
  });
  db.account?.push({
    id: `account-${id}`,
    accountId: id,
    providerId: "credential",
    userId: id,
    password: await password.hash(PASSWORD),
    createdAt: new Date(),
    updatedAt: new Date(),
  });
};

const addMember = (userId: string, role: string) =>
  db.member?.push({
    id: `member-${userId}`,
    organizationId: ORGANIZATION,
    userId,
    role,
    createdAt: new Date(),
  });

const signIn = async (id: string) => {
  const response = await call("/sign-in/email", {
    body: { email: `${id}@example.com`, password: PASSWORD },
  });
  expect(response.status).toBe(200);
  return cookieOf(response);
};

const memberIds = () => db.member?.map(({ userId }) => userId);
const MEMBERS = `/v2/instance/organizations/${ORGANIZATION}/members`;

/** The answers of Google and GitHub to the server, or undefined for Strait. */
const providerAnswer = async (url: URL): Promise<Response | undefined> => {
  if (url.hostname === "www.googleapis.com") {
    const key = await exportJWK(googleKeys.publicKey);
    return Response.json({ keys: [{ ...key, kid: "key-1", alg: "RS256" }] });
  }
  if (url.pathname === "/login/oauth/access_token") {
    return Response.json({
      access_token: "github-token",
      token_type: "bearer",
    });
  }
  if (url.pathname === "/user/emails") {
    return Response.json([{ ...github, primary: true }]);
  }
  if (url.pathname === "/user") {
    return Response.json({ id: 1, login: "person", email: github.email });
  }
};

const answer = async (input: string | URL, init: RequestInit = {}) => {
  const url = new URL(input);
  const fromProvider = await providerAnswer(url);
  if (fromProvider) {
    return fromProvider;
  }
  const members = init.body
    ? JSON.parse(String(init.body)).members?.map(
        (member: { user_id: string; role: string }) =>
          `${member.user_id}:${member.role}`
      )
    : undefined;
  strait.push([init.method, url.pathname, members].filter(Boolean).join(" "));
  return Response.json({});
};

beforeAll(async () => {
  await getAuth();
  googleKeys = await generateKeyPair("RS256");
}, 30_000);

beforeEach(() => {
  for (const table of TABLES) {
    db[table] = [];
  }
  db.organization?.push({
    id: ORGANIZATION,
    name: "Org",
    slug: "org",
    createdAt: new Date(),
  });
  strait.length = 0;
  emails.length = 0;
  vi.stubGlobal("fetch", vi.fn(answer));
});

describe("the members that Strait has", () => {
  beforeEach(async () => {
    await addUser("owner");
    await addUser("person");
    addMember("owner", "owner");
    addMember("person", "admin");
  });

  it("are sent again after a removal is done", async () => {
    const cookie = await signIn("owner");
    const response = await call("/organization/remove-member", {
      cookie,
      body: { memberIdOrEmail: "member-person", organizationId: ORGANIZATION },
    });

    expect(response.status).toBe(200);
    expect(memberIds()).toEqual(["owner"]);
    expect(strait).toEqual([
      `DELETE ${MEMBERS}/person`,
      `PUT ${MEMBERS} owner:owner`,
    ]);
  });

  it("are sent again after a person left", async () => {
    const response = await call("/organization/leave", {
      cookie: await signIn("person"),
      body: { organizationId: ORGANIZATION },
    });

    expect(response.status).toBe(200);
    expect(memberIds()).toEqual(["owner"]);
    expect(strait).toEqual([
      `DELETE ${MEMBERS}/person`,
      `PUT ${MEMBERS} owner:owner`,
    ]);
  });

  it.each([
    ["nobody is signed in", undefined],
    ["the only owner asks", "owner"],
    ["a person from outside asks", "stranger"],
  ])("are left alone by a refused leave: %s", async (_name, who) => {
    await addUser("stranger");
    const cookie = who ? await signIn(who) : undefined;
    const response = await call("/organization/leave", {
      cookie,
      body: { organizationId: ORGANIZATION },
    });

    expect(response.status).toBeGreaterThanOrEqual(400);
    expect(strait).toEqual([]);
    expect(memberIds()).toEqual(["owner", "person"]);
  });

  it("stay removed after the organization is deleted", async () => {
    const cookie = await signIn("owner");
    await (await getAuth()).api.deleteOrganization({
      body: { organizationId: ORGANIZATION },
      headers: new Headers({ cookie }),
    });

    expect(db.organization).toEqual([]);
    const removals = [`DELETE ${MEMBERS}/owner`, `DELETE ${MEMBERS}/person`];
    expect(strait).toEqual([...removals, ...removals]);
  });

  it("get no invitation with two roles", async () => {
    const response = await call("/organization/invite-member", {
      cookie: await signIn("owner"),
      body: {
        email: "new@example.com",
        role: ["admin", "member"],
        organizationId: ORGANIZATION,
      },
    });

    expect(response.status).toBe(400);
    expect(db.invitation).toEqual([]);
  });
});

describe("the active project of a session", () => {
  it("has its prefix for a person whose row holds the UUID", async () => {
    const uuid = "0190c7b2-0000-7000-8000-00000000beef";
    await addUser("person", { activeProjectId: uuid });
    const cookie = await signIn("person");

    const session = await (await getAuth()).api.getSession({
      headers: new Headers({ cookie }),
    });

    expect(session?.user.activeProjectId).toBe(publicId("prj", uuid));
    expect(db.user?.[0]?.activeProjectId).toBe(uuid);
  });
});

describe("a route that the browser may not call", () => {
  it("does not delete an organization", async () => {
    await addUser("owner");
    addMember("owner", "owner");
    const cookie = await signIn("owner");

    for (const path of [
      "/organization/delete",
      "/organization/delete/",
      "/organization//delete",
      "/organization/%64elete",
    ]) {
      const response = await call(path, {
        cookie,
        body: { organizationId: ORGANIZATION },
      });
      expect(response.status, path).toBe(404);
    }
    expect(db.organization).toHaveLength(1);
    expect(strait).toEqual([]);
  });

  it.each([
    ["/token", undefined],
    ["/list-sessions", undefined],
    ["/get-access-token", { providerId: "google" }],
    ["/refresh-token", { providerId: "google" }],
  ])("gives no token: %s", async (path, body) => {
    await addUser("person");
    const cookie = await signIn("person");

    expect((await call(path, { cookie, body })).status).toBe(404);
  });

  it("gives no token of the API with the session", async () => {
    await addUser("person");
    const response = await call("/get-session", {
      cookie: await signIn("person"),
    });

    expect((await response.json()).user.id).toBe("person");
    expect(response.headers.get("set-auth-jwt")).toBeNull();
    expect(response.headers.get("access-control-expose-headers")).toBeNull();
  });
});

const signInWithGoogle = async (email: string, verified: boolean) => {
  const idToken = await new SignJWT({
    email,
    email_verified: verified,
    name: "Person",
  })
    .setProtectedHeader({ alg: "RS256", kid: "key-1" })
    .setSubject("google-1")
    .setIssuer("https://accounts.google.com")
    .setAudience("google-client")
    .setIssuedAt()
    .setExpirationTime("5m")
    .sign(googleKeys.privateKey);
  return call("/one-tap/callback", { body: { idToken } });
};

const signInWithGithub = async (email: string, verified: boolean) => {
  Object.assign(github, { email, verified });
  const started = await call("/sign-in/social", {
    body: { provider: "github", callbackURL: "/app" },
  });
  const state = new URL((await started.json()).url).searchParams.get("state");
  return call(`/callback/github?code=code&state=${state}`, {
    cookie: cookieOf(started),
  });
};

const linkedTo = () =>
  db.account
    ?.filter(({ providerId }) => providerId !== "credential")
    .map(({ userId }) => userId);

const sessionsOf = () => db.session?.map(({ userId }) => userId);

describe.each([
  ["Google One Tap", signInWithGoogle, "google", "google-1"],
  ["the callback of GitHub", signInWithGithub, "github", "1"],
])("a sign-in with %s", (_name, signInWithProvider, providerId, accountId) => {
  it("does not join the account of an email that the provider did not verify", async () => {
    await addUser("person");
    await signInWithProvider("person@example.com", false);

    expect(sessionsOf()).toEqual([]);
    expect(linkedTo()).toEqual([]);
  });

  it("joins the account of an email that both have verified", async () => {
    await addUser("person");
    await signInWithProvider("person@example.com", true);

    expect(sessionsOf()).toEqual(["person"]);
    expect(linkedTo()).toEqual(["person"]);
  });

  it("does not join an account whose own email was never verified", async () => {
    await addUser("person", { emailVerified: false });
    await signInWithProvider("person@example.com", true);

    expect(sessionsOf()).toEqual([]);
    expect(linkedTo()).toEqual([]);
  });

  it("makes an account only from an email that the provider verified", async () => {
    await signInWithProvider("new@example.com", false);
    expect(db.user).toEqual([]);
    expect(sessionsOf()).toEqual([]);

    await signInWithProvider("new@example.com", true);
    expect(db.user?.map(({ email }) => email)).toEqual(["new@example.com"]);
    expect(sessionsOf()).toHaveLength(1);
  });

  it("opens no session for an account whose email is still not verified", async () => {
    await addUser("person", { emailVerified: false });
    db.account?.push({
      id: "provider-account",
      accountId,
      providerId,
      userId: "person",
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await signInWithProvider("person@example.com", false);

    expect(sessionsOf()).toEqual([]);
  });
});

const LINK_IN_MAIL = /http:\/\/localhost:5173\/api\/auth(\S+)/;
const NEW_PASSWORD = "another-long-password-2";

/** Signs up as a new person, and gives the cookies of that browser. */
const signUp = async (password = PASSWORD) => {
  const response = await call("/sign-up/email", {
    body: {
      name: "Person",
      email: "person@example.com",
      password,
      callbackURL: "/app?tab=runs",
    },
  });
  expect(response.status).toBe(200);
  return cookieOf(response);
};

/** The path of the link in the last mail, under the routes of sign-in. */
const lastLink = () => LINK_IN_MAIL.exec(emails.at(-1)?.text ?? "")?.[1] ?? "";

const askForMagicLink = async () => {
  await call("/sign-in/magic-link", {
    body: { email: "person@example.com", callbackURL: "/app?tab=runs" },
  });
  return lastLink();
};

const passwordWorks = async (password: string) => {
  const { status } = await call("/sign-in/email", {
    body: { email: "person@example.com", password },
  });
  return status === 200;
};

const locationOf = (response: Response) =>
  new URL(response.headers.get("location") ?? "", BASE_URL);

describe.each([
  ["the link of the sign-up", () => Promise.resolve(lastLink())],
  ["a magic link", askForMagicLink],
])("the first proof of an email with %s", (_name, getLink) => {
  it("ends the access that the account collected before it", async () => {
    await signUp();
    const userId = db.user?.[0]?.id;
    const row = { userId, createdAt: new Date(), updatedAt: new Date() };
    db.account?.push({
      ...row,
      id: "google-account",
      accountId: "google-1",
      providerId: "google",
    });
    db.passkey?.push({ id: "passkey-1", userId });
    db.passkey?.push({ id: "passkey-2", userId: "somebody-else" });
    Object.assign(db.user?.[0] ?? {}, { twoFactorEnabled: true });
    db.twoFactor?.push({ id: "two-factor-1", userId });
    db.twoFactor?.push({ id: "two-factor-2", userId: "somebody-else" });
    db.session?.push({
      ...row,
      id: "old-session",
      token: "old",
      expiresAt: new Date(Date.now() + 60_000),
    });

    await call(await getLink());

    expect(db.user?.[0]?.emailVerified).toBe(true);
    expect(db.account).toEqual([]);
    expect(db.passkey?.map(({ id }) => id)).toEqual(["passkey-2"]);
    expect(db.user?.[0]?.twoFactorEnabled).toBe(false);
    expect(db.twoFactor?.map(({ id }) => id)).toEqual(["two-factor-2"]);
    expect(db.session?.map(({ id }) => id)).not.toContain("old-session");
  });

  it("ends the password of another browser and leads to a new one", async () => {
    await signUp();
    const response = await call(await getLink());

    expect(await passwordWorks(PASSWORD)).toBe(false);
    expect(response.status).toBe(302);
    const page = locationOf(response);
    expect(page.origin + page.pathname).toBe(`${BASE_URL}/reset-password`);
    expect(page.searchParams.get("reason")).toBe("verified");
    expect(page.searchParams.get("redirect")).toBe("/app?tab=runs");

    const reset = await call("/reset-password", {
      body: {
        token: page.searchParams.get("token"),
        newPassword: NEW_PASSWORD,
      },
    });
    expect(reset.status).toBe(200);
    expect(await passwordWorks(NEW_PASSWORD)).toBe(true);
    expect(await passwordWorks(PASSWORD)).toBe(false);
  });

  it("keeps the password of the browser that signed up", async () => {
    const cookie = await signUp();
    const response = await call(await getLink(), { cookie });

    expect(locationOf(response).pathname).toBe("/app");
    expect(db.user?.[0]?.emailVerified).toBe(true);
    expect(await passwordWorks(PASSWORD)).toBe(true);
  });

  it("ends a password that this browser did not choose", async () => {
    await signUp();
    const link = await getLink();
    // The account exists, so this sign-up changes nothing.
    const cookie = await signUp(NEW_PASSWORD);
    expect(cookie).not.toBe("");
    const response = await call(link, { cookie });

    expect(locationOf(response).pathname).toBe("/reset-password");
    expect(await passwordWorks(PASSWORD)).toBe(false);
    expect(await passwordWorks(NEW_PASSWORD)).toBe(false);
  });

  it("takes no cookie that the dashboard did not sign", async () => {
    const cookie = await signUp();
    const [name] = cookie.split("=");
    const forged = `${name}=${db.user?.[0]?.id}.${"A".repeat(43)}=`;
    await call(await getLink(), { cookie: forged });

    expect(await passwordWorks(PASSWORD)).toBe(false);
  });

  it("changes nothing when Strait cannot be told of the ended sessions", async () => {
    vi.stubEnv("SESSION_AUDIENCE", "strait-dashboard");
    await signUp();
    db.session?.push({
      id: "old-session",
      userId: db.user?.[0]?.id,
      token: "old",
      expiresAt: new Date(Date.now() + 60_000),
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    const link = await getLink();
    vi.stubGlobal("fetch", () => Promise.reject(new Error("down")));
    const response = await call(link).catch(() => undefined);
    vi.stubEnv("SESSION_AUDIENCE", undefined);

    expect(response?.status ?? 500).toBeGreaterThanOrEqual(500);
    expect(db.user?.[0]?.emailVerified).toBe(false);
  });

  it("happens once, and a later link leaves the new password", async () => {
    await signUp();
    const first = await getLink();
    const page = locationOf(await call(first));
    await call("/reset-password", {
      body: {
        token: page.searchParams.get("token"),
        newPassword: NEW_PASSWORD,
      },
    });
    const again = await call(await getLink());

    expect(locationOf(again).pathname).toBe("/app");
    expect(await passwordWorks(NEW_PASSWORD)).toBe(true);
  });
});

describe("a sign-up", () => {
  it("answers the same for an email that has an account", async () => {
    const names = (cookie: string) =>
      cookie.split("; ").map((part) => part.split("=")[0]);
    const first = names(await signUp());

    expect(first).toHaveLength(1);
    expect(names(await signUp())).toEqual(first);
    expect(db.user).toHaveLength(1);
  });

  it("gives its cookie to the server only, for a day", async () => {
    const response = await call("/sign-up/email", {
      body: { name: "P", email: "p@example.com", password: PASSWORD },
    });

    const [cookie] = response.headers.getSetCookie();
    expect(cookie).toContain("HttpOnly");
    expect(cookie).toContain("SameSite=Lax");
    expect(cookie).toContain("Path=/");
    expect(cookie).toContain("Max-Age=86400");
  });
});

it("a refused link proves no email", async () => {
  await signUp();
  for (const path of [
    "/verify-email?token=wrong&callbackURL=/app",
    "/magic-link/verify?token=wrong&callbackURL=/app",
  ]) {
    await call(path);
  }
  const link = await askForMagicLink();
  for (const row of db.verification ?? []) {
    row.expiresAt = new Date(Date.now() - 1000);
  }
  await call(link);

  expect(db.user?.[0]?.emailVerified).toBe(false);
  expect(db.account).toHaveLength(1);
  expect(db.session).toEqual([]);
});
