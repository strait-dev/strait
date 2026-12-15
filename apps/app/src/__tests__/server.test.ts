import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const appFetch = vi.fn(
  (_request: Request): Promise<Response> => Promise.resolve(new Response("ok"))
);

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

  it("strips spoofed forwarding headers and adds security headers", async () => {
    const entry = await loadEntry();
    appFetch.mockImplementationOnce((request: Request) => {
      expect(request.headers.get("x-forwarded-for")).toBeNull();
      expect(request.headers.get("x-strait-client-ip")).toBe("192.0.2.25");
      return Promise.resolve(
        new Response("ok", { headers: { "Content-Type": "text/html" } })
      );
    });
    const request = new Request("http://app.test/login", {
      headers: {
        "X-Forwarded-For": "203.0.113.9",
        "X-Strait-Client-Ip": "203.0.113.9",
      },
    });
    Object.defineProperty(request, "ip", { value: "192.0.2.25" });

    const response = await entry.fetch(request);

    expect(appFetch).toHaveBeenCalledWith(
      expect.objectContaining({
        headers: expect.any(Headers),
      })
    );
    expect(response.headers.get("X-Content-Type-Options")).toBe("nosniff");
    expect(response.headers.get("X-Frame-Options")).toBe("DENY");
    expect(response.headers.get("Content-Security-Policy")).toContain(
      "frame-ancestors 'none'"
    );
    expect(response.headers.get("Cache-Control")).toBe("no-store");
  });
});
