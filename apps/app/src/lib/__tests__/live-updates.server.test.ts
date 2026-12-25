// @vitest-environment node
import { readdirSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { exportPKCS8, generateKeyPair, jwtVerify } from "jose";
import {
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { Route } from "@/routes/api/live";

const { getSession, captureException } = vi.hoisted(() => ({
  getSession: vi.fn(),
  captureException: vi.fn(),
}));
vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => new Request("http://app.test/"),
  getRequestHeaders: () => new Headers({ cookie: "session=ana" }),
}));
vi.mock("@/lib/auth.server", () => ({
  getAuth: async () => ({ api: { getSession } }),
}));
vi.mock("@/lib/sentry", () => ({ captureException }));

const SECRET = "the-internal-secret";
const UPDATE = 'event: activity\ndata: {"event_id":"evt_1"}\n\n';

const fetchMock = vi.fn();
const openLive = (
  headers: Record<string, string> = {},
  signal?: AbortSignal
) => {
  const { GET } = Route.options.server?.handlers as unknown as {
    GET: (context: { request: Request }) => Promise<Response>;
  };
  return GET({
    request: new Request("https://dashboard.test/api/live", {
      headers,
      signal,
    }),
  });
};

let keys: Awaited<ReturnType<typeof generateKeyPair>>;
beforeAll(async () => {
  keys = await generateKeyPair("RS256", { extractable: true });
});

beforeEach(async () => {
  getSession.mockReset().mockResolvedValue({
    user: { id: "user-ana", activeProjectId: "project-ana" },
    session: {
      id: "session-ana",
      expiresAt: new Date(Date.now() + 3_600_000),
    },
  });
  captureException.mockReset();
  fetchMock.mockReset().mockImplementation(
    async () =>
      new Response(UPDATE, {
        headers: {
          "Content-Type": "text/event-stream",
          "X-Internal": "of the API",
        },
      })
  );
  vi.stubGlobal("fetch", fetchMock);
  vi.stubEnv("STRAIT_API_URL", "https://api.test");
  vi.stubEnv("INTERNAL_SECRET", SECRET);
  vi.stubEnv("SESSION_ISSUER", "https://dashboard.test");
  vi.stubEnv("SESSION_AUDIENCE", "strait-session");
  vi.stubEnv("OIDC_PRIVATE_KEY_PEM", await exportPKCS8(keys.privateKey));
});

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe("E2E-035 the stream of the dashboard", () => {
  it("asks the API with the token of the person and passes the updates on", async () => {
    const response = await openLive({ "sec-fetch-site": "same-origin" });

    const [url, sent] = fetchMock.mock.calls[0] ?? [];
    expect(url).toBe("https://api.test/v2/activity/stream");
    const headers = new Headers(sent.headers);
    expect(headers.get("Accept")).toBe("text/event-stream");
    expect(headers.get("X-Project-Id")).toBe("project-ana");
    const token = (headers.get("Authorization") ?? "").replace("Bearer ", "");
    const { payload } = await jwtVerify(token, keys.publicKey);
    expect(payload.sub).toBe("user-ana");
    expect(JSON.stringify([...headers])).not.toContain(SECRET);

    expect(response.status).toBe(200);
    expect(Object.fromEntries(response.headers)).toEqual({
      "cache-control": "no-store, no-transform",
      "content-type": "text/event-stream",
      "x-accel-buffering": "no",
    });
    const body = await response.text();
    expect(body).toBe(UPDATE);
    expect(body).not.toContain(token);
  });

  it("passes an update on while the stream goes on", async () => {
    let feed: ReadableStreamDefaultController<Uint8Array> | undefined;
    fetchMock.mockResolvedValue(
      new Response(
        new ReadableStream<Uint8Array>({
          start: (controller) => {
            feed = controller;
          },
        })
      )
    );
    const reader = (await openLive()).body?.getReader();

    feed?.enqueue(new TextEncoder().encode(UPDATE));

    const { done, value } = (await reader?.read()) ?? {};
    expect(done).toBe(false);
    expect(new TextDecoder().decode(value)).toBe(UPDATE);
  });

  it("makes no call without a session", async () => {
    getSession.mockResolvedValue(null);

    const response = await openLive();

    expect(response.status).toBe(401);
    expect(fetchMock).not.toHaveBeenCalled();
    expect(captureException).not.toHaveBeenCalled();
  });

  it.each([
    "cross-site",
    "same-site",
    "none",
  ])("refuses a request that is %s", async (site) => {
    const response = await openLive({ "sec-fetch-site": site });

    expect(response.status).toBe(403);
    expect(getSession).not.toHaveBeenCalled();
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it.each([
    [403, 403, 0],
    [429, 429, 0],
    [503, 503, 0],
    [500, 502, 1],
  ])("answers %s of the API with %s and not with its words", async (from, to, reports) => {
    fetchMock.mockResolvedValue(
      Response.json({ error: "private detail" }, { status: from })
    );

    const response = await openLive();

    expect(response.status).toBe(to);
    expect(await response.text()).toBe("");
    expect(captureException).toHaveBeenCalledTimes(reports);
  });

  it("ends the call to the API when the browser goes away", async () => {
    const browser = new AbortController();
    await openLive({}, browser.signal);
    const sent = fetchMock.mock.calls[0]?.[1].signal as AbortSignal;
    expect(sent.aborted).toBe(false);

    browser.abort();

    expect(sent.aborted).toBe(true);
  });
});

describe("EVT-210 only the live updates ask on a timer", () => {
  it("finds no query with an interval of its own", () => {
    const src = resolve(import.meta.dirname, "../..");
    const files = readdirSync(src, {
      recursive: true,
      encoding: "utf8",
    }).filter(
      (file) =>
        (file.endsWith(".ts") || file.endsWith(".tsx")) &&
        !file.includes("__tests__")
    );

    expect(files.length).toBeGreaterThan(100);
    expect(
      files.filter((file) =>
        readFileSync(join(src, file), "utf8").includes("refetchInterval")
      )
    ).toEqual([]);
  });
});
