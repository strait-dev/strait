import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from "@tanstack/react-router";
import { makeSignature } from "better-auth/crypto";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { getAuth } from "@/lib/auth.server";
import { readConsentRequest } from "@/lib/oauth-consent.server";
import { Route } from "../consent";

const secret = "test-secret-at-least-32-chars-long";
const CALLBACK = "https://attacker.example/cb";

const db = vi.hoisted(() => {
  process.env.AUTH_DATABASE_URL = "postgresql://test:test@localhost/test";
  process.env.BETTER_AUTH_URL = "http://localhost:5173";
  process.env.BETTER_AUTH_SECRET = "test-secret-at-least-32-chars-long";
  process.env.OAUTH_APPS_ENABLED = "true";
  return {
    client: {
      id: "1",
      clientId: "client-1",
      name: "Strait CLI",
      disabled: false,
      redirectUris: ["https://attacker.example/cb"],
    },
  };
});

vi.mock("pg", () => {
  const later = new Date(Date.now() + 30 * 86_400_000);
  const now = new Date();
  const tables: [string, Record<string, unknown>][] = [
    ['from "oauthClient"', db.client],
    [
      'from "session"',
      {
        id: "s-1",
        userId: "u-1",
        token: "token-1",
        expiresAt: later,
        createdAt: now,
        updatedAt: now,
      },
    ],
    [
      'from "user"',
      { id: "u-1", email: "a@example.com", emailVerified: true, name: "A" },
    ],
  ];
  const query = vi.fn((sql: unknown) => {
    const row = tables.find(([from]) => String(sql).includes(from))?.[1];
    return Promise.resolve({ rows: row ? [row] : [], rowCount: row ? 1 : 0 });
  });
  return {
    Pool: class {
      query = query;
      connect = () => Promise.resolve({ query, release: vi.fn() });
      end = vi.fn();
      on = vi.fn();
    },
  };
});

vi.mock("@/lib/resend.server", () => ({ sendEmail: vi.fn() }));

/** The query as the OAuth provider writes it: with a name for each signed parameter, and the signature. */
async function signedQuery(over: Record<string, string> = {}) {
  const params = new URLSearchParams({
    response_type: "code",
    client_id: "client-1",
    redirect_uri: CALLBACK,
    scope: "openid email jobs:read",
    state: "12345678901234567890",
    exp: String(Math.floor(Date.now() / 1000) + 600),
    ...over,
  });
  for (const name of [...params.keys(), "ba_param"].sort()) {
    params.append("ba_param", name);
  }
  params.sort();
  params.set("sig", await makeSignature(params.toString(), secret));
  return params.toString();
}

async function sessionHeaders() {
  const { authCookies } = await (await getAuth()).$context;
  const signature = await makeSignature("token-1", secret);
  return new Headers({
    cookie: `${authCookies.sessionToken.name}=${encodeURIComponent(`token-1.${signature}`)}`,
  });
}

describe("the consent page", { timeout: 30_000 }, () => {
  beforeEach(() => {
    db.client.disabled = false;
  });

  // Any person with an account can register an app with any name, so the address that gets the code is
  // the one thing on the page that tells a person whom they let in.
  it("can name the host that gets the code", async () => {
    const request = await readConsentRequest(await signedQuery());
    expect(request).toEqual({
      clientName: "Strait CLI",
      redirectHost: "attacker.example",
      scopes: ["openid", "email", "jobs:read"],
    });
  });

  it("has no list of addresses from the public call of the provider", async () => {
    const client = await ((await getAuth()).api as any).getOAuthClientPublic({
      query: { client_id: "client-1" },
      headers: await sessionHeaders(),
    });
    expect(client.client_name).toBe("Strait CLI");
    expect(client.redirect_uris).toEqual([]);
  });

  it.each([
    [
      "an address the app did not register",
      { redirect_uri: "https://x.example/cb" },
    ],
    ["no address", { redirect_uri: "" }],
    ["no scope", { scope: "" }],
    ["claims that are not JSON", { claims: "{" }],
  ])("is refused with %s", async (_name, over) => {
    expect(await readConsentRequest(await signedQuery(over))).toBeNull();
  });

  it.each([
    "client_id",
    "redirect_uri",
    "scope",
    "claims",
  ])("is refused when %s is there twice", async (name) => {
    const twice = new URLSearchParams(await signedQuery({ claims: "{}" }));
    twice.append(name, twice.get(name) ?? "");
    expect(await readConsentRequest(twice.toString())).toBeNull();
  });

  it("is refused for an app that is off", async () => {
    db.client.disabled = true;
    expect(await readConsentRequest(await signedQuery())).toBeNull();
  });

  it("keeps the signed query in the address as it came", async () => {
    const root = createRootRoute();
    const page = createRoute({
      getParentRoute: () => root,
      path: "/oauth/consent",
      validateSearch: Route.options.validateSearch,
    });
    const router = createRouter({
      routeTree: root.addChildren([page]),
      history: createMemoryHistory({
        initialEntries: [`/oauth/consent?${await signedQuery()}`],
      }),
    });
    // The router sends a person to the second address when the two differ.
    expect(
      router.buildLocation({
        to: "/oauth/consent",
        search: true,
        _includeValidateSearch: true,
      } as never).publicHref
    ).toBe(router.latestLocation.publicHref);
  });

  it("sends a query that the provider accepts, and one it refuses when changed", async () => {
    const api = (await getAuth()).api as any;
    const headers = await sessionHeaders();
    const query = await signedQuery();
    const denied = await api.oauth2Consent({
      body: { accept: false, oauth_query: query },
      headers,
    });
    expect(new URL(denied.url).host).toBe("attacker.example");
    expect(new URL(denied.url).searchParams.get("error")).toBe("access_denied");

    await expect(
      api.oauth2Consent({
        body: { accept: false, oauth_query: query.replace("jobs", "runs") },
        headers,
      })
    ).rejects.toMatchObject({ body: { error: "invalid_signature" } });
  });
});
