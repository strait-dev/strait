import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const appFetch = vi.fn(() => Promise.resolve(new Response("ok")));

vi.mock("../../instrument.server", () => ({}));
vi.mock("@sentry/tanstackstart-react", () => ({
  wrapFetchWithSentry: <T>(entry: T) => entry,
}));
vi.mock("@tanstack/react-start/server-entry", () => ({
  default: { fetch: appFetch },
  createServerEntry: <T>(entry: T) => entry,
}));
vi.mock("@/lib/well-known-oauth.server", () => ({
  handleWellKnownOAuthRequest: () => Promise.resolve(null),
}));

type Entry = { fetch: (request: Request) => Promise<Response> };

const loadEntry = async (): Promise<Entry> =>
  (await import("@/server")).default as unknown as Entry;

// The container healthcheck probes /login, so a misconfigured mail setting must be
// reported once at startup and must not stop a request from being served.
describe("the server entry with real mail and no from address", () => {
  let logged: string[];

  beforeEach(() => {
    vi.stubEnv("RESEND_API_KEY", "re_real_key");
    vi.stubEnv("RESEND_FROM_EMAIL", "");
    vi.stubEnv("LOCAL_EMAIL_OUTBOX", "");
    appFetch.mockClear();
    logged = [];
    vi.spyOn(console, "error").mockImplementation((line: unknown) => {
      logged.push(String(line));
    });
    vi.spyOn(console, "log").mockImplementation(() => undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it("answers the health probe", async () => {
    const entry = await loadEntry();

    const response = await entry.fetch(new Request("http://app.test/login"));

    expect(response.status).toBe(200);
    expect(appFetch).toHaveBeenCalledTimes(1);
  });

  it("reports the setting once at startup, not on every request", async () => {
    const entry = await loadEntry();
    expect(logged).toHaveLength(1);
    expect(JSON.parse(logged[0])).toMatchObject({
      msg: "email_config_invalid",
      error: expect.stringContaining("RESEND_FROM_EMAIL is required"),
    });

    for (let i = 0; i < 3; i++) {
      await entry.fetch(new Request("http://app.test/app"));
    }

    expect(logged).toHaveLength(1);
    expect(appFetch).toHaveBeenCalledTimes(3);
  });

  it("logs nothing when the mail setting is complete", async () => {
    vi.stubEnv("RESEND_FROM_EMAIL", "noreply@mail.example.com");

    await loadEntry();

    expect(logged).toEqual([]);
  });
});
