// @vitest-environment node
import { AsyncLocalStorage } from "node:async_hooks";
import { Effect } from "effect";
import { decodeJwt, exportPKCS8, generateKeyPair, jwtVerify } from "jose";
import {
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { apiRequest, apiResponseEffect } from "@/lib/api-client.server";

const SECRET = "the-internal-secret";
const FIVE_MINUTES = 300;

// Each simulated browser request has its own cookie, as on the server.
const server = vi.hoisted(() => ({
  cookie: undefined as unknown as AsyncLocalStorage<string>,
  getSession: undefined as unknown as ReturnType<typeof vi.fn>,
}));
server.cookie = new AsyncLocalStorage<string>();
server.getSession = vi.fn();

vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => new Request("http://app.test/"),
  getRequestHeaders: () =>
    new Headers({ cookie: server.cookie.getStore() ?? "" }),
}));
vi.mock("@/lib/auth.server", () => ({
  getAuth: async () => ({ api: { getSession: server.getSession } }),
}));

type Person = {
  user: { id: string; activeProjectId: string };
  session: { id: string; expiresAt: Date };
};
const signedIn = new Map<string, Person>();

const signIn = (name: string, expiresInSeconds = 3600) => {
  signedIn.set(name, {
    user: { id: `user-${name}`, activeProjectId: `project-${name}` },
    session: {
      id: `session-${name}`,
      expiresAt: new Date(Date.now() + expiresInSeconds * 1000),
    },
  });
};

/** Runs a server function as the browser that holds the cookie of `name`. */
const as = <T>(name: string, run: () => Promise<T>) =>
  server.cookie.run(name, run);

const fetchMock = vi.fn();
const sentHeaders = (call = 0) =>
  new Headers(fetchMock.mock.calls[call]?.[1].headers);
const sentToken = (call = 0) =>
  (sentHeaders(call).get("Authorization") ?? "").replace("Bearer ", "");

let keys: Awaited<ReturnType<typeof generateKeyPair>>;
beforeAll(async () => {
  keys = await generateKeyPair("RS256", { extractable: true });
});

beforeEach(async () => {
  signedIn.clear();
  server.getSession.mockReset();
  server.getSession.mockImplementation(
    async ({ headers }: { headers: Headers }) =>
      signedIn.get(headers.get("cookie") ?? "") ?? null
  );
  fetchMock.mockReset();
  fetchMock.mockImplementation(async () => Response.json({ ok: true }));
  vi.stubGlobal("fetch", fetchMock);
  vi.stubEnv("INTERNAL_SECRET", SECRET);
  vi.stubEnv("SESSION_ISSUER", "https://dashboard.test");
  vi.stubEnv("SESSION_AUDIENCE", "strait-session");
  vi.stubEnv("OIDC_PRIVATE_KEY_PEM", await exportPKCS8(keys.privateKey));
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe("a call for a signed-in person", () => {
  it("carries their session token and never the internal secret", async () => {
    signIn("ana");

    await as("ana", () =>
      apiRequest("POST", "/v2/jobs/{job_id}/trigger", {
        path: { job_id: "job-1" },
        body: { payload: { name: "a" } },
      })
    );

    const { payload } = await jwtVerify(sentToken(), keys.publicKey, {
      issuer: "https://dashboard.test",
      audience: "strait-session",
    });
    expect(payload).toMatchObject({
      sub: "user-ana",
      sid: "session-ana",
      token_use: "session",
      project_id: "project-ana",
    });
    expect([...sentHeaders().keys()].sort()).toEqual([
      "authorization",
      "content-type",
      "x-project-id",
    ]);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(JSON.stringify([url, init])).not.toContain(SECRET);
    expect(url).not.toContain(sentToken());
  });

  it("carries the token on a stream too", async () => {
    signIn("ana");
    fetchMock.mockResolvedValue(new Response("event: activity\n\n"));

    const response = await as("ana", () =>
      Effect.runPromise(
        apiResponseEffect("/v2/runs/{run_id}/result", {
          path: { run_id: "run-1" },
        })
      )
    );

    expect(decodeJwt(sentToken()).sub).toBe("user-ana");
    expect(sentHeaders().has("X-Internal-Secret")).toBe(false);
    expect(await response.text()).toBe("event: activity\n\n");
  });

  it("keeps the token out of the error that the browser gets", async () => {
    signIn("ana");
    fetchMock.mockResolvedValue(new Response("no", { status: 403 }));

    const error = await as("ana", () =>
      apiRequest("GET", "/v2/roles").catch((caught: unknown) => caught)
    );

    expect(sentToken()).not.toBe("");
    expect(String(error)).toContain("failed (403)");
    expect(
      JSON.stringify(error, Object.getOwnPropertyNames(error))
    ).not.toContain(sentToken());
  });
});

describe("without a session the API is not called", () => {
  it("when nobody is signed in", async () => {
    await expect(
      as("nobody", () => apiRequest("GET", "/v2/jobs"))
    ).rejects.toThrow("Unauthorized");
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("when the session cannot be read", async () => {
    server.getSession.mockRejectedValue(new Error("database is down"));

    await expect(
      as("ana", () => apiRequest("GET", "/v2/jobs"))
    ).rejects.toThrow("Unable to read the session");
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it.each([
    "SESSION_ISSUER",
    "SESSION_AUDIENCE",
    "OIDC_PRIVATE_KEY_PEM",
  ])("when %s is not set, though the internal secret is", async (name) => {
    signIn("ana");
    vi.stubEnv(name, "");

    await expect(
      as("ana", () => apiRequest("GET", "/v2/jobs"))
    ).rejects.toThrow("Unable to sign a session token");
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("when the person signed out since their last call", async () => {
    signIn("ana");
    await as("ana", () => apiRequest("GET", "/v2/jobs"));

    signedIn.delete("ana");

    await expect(
      as("ana", () => apiRequest("GET", "/v2/jobs"))
    ).rejects.toThrow("Unauthorized");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});

describe("the life of a token", () => {
  it("starts again with each call, so a long visit never uses an old one", async () => {
    vi.useFakeTimers({
      now: new Date("2026-12-19T12:00:00Z"),
      toFake: ["Date"],
    });
    signIn("ana");

    await as("ana", () => apiRequest("GET", "/v2/jobs"));
    vi.setSystemTime(new Date("2026-12-19T12:10:00Z"));
    await as("ana", () => apiRequest("GET", "/v2/jobs"));

    const [first, second] = [decodeJwt(sentToken(0)), decodeJwt(sentToken(1))];
    expect(Number(first.exp) - Number(first.iat)).toBe(FIVE_MINUTES);
    expect(Number(second.iat) - Number(first.iat)).toBe(600);
    expect(Number(second.exp) - Number(second.iat)).toBe(FIVE_MINUTES);
  });

  it("ends with the session when that is sooner", async () => {
    vi.useFakeTimers({
      now: new Date("2026-12-19T12:00:00Z"),
      toFake: ["Date"],
    });
    signIn("ana", 60);

    await as("ana", () => apiRequest("GET", "/v2/jobs"));

    const { exp, iat } = decodeJwt(sentToken());
    expect(Number(exp) - Number(iat)).toBe(60);
  });
});

describe("two people on one server", () => {
  it("each get their own token and project when their calls overlap", async () => {
    signIn("ana");
    signIn("ben");
    // The session of the first person resolves after that of the second.
    server.getSession.mockImplementation(
      async ({ headers }: { headers: Headers }) => {
        const name = headers.get("cookie") ?? "";
        await new Promise((done) => setTimeout(done, name === "ana" ? 20 : 1));
        return signedIn.get(name) ?? null;
      }
    );
    fetchMock.mockImplementation((_url, init: RequestInit) => {
      const token = new Headers(init.headers).get("Authorization") ?? "";
      return Promise.resolve(
        Response.json({
          sub: decodeJwt(token.replace("Bearer ", "")).sub,
          project: new Headers(init.headers).get("X-Project-Id"),
        })
      );
    });

    const answers = await Promise.all(
      ["ana", "ben", "ana", "ben"].map((name) =>
        as(name, () => apiRequest("GET", "/v2/jobs"))
      )
    );

    const ana = { sub: "user-ana", project: "project-ana" };
    const ben = { sub: "user-ben", project: "project-ben" };
    expect(answers).toEqual([ana, ben, ana, ben]);
  });
});
