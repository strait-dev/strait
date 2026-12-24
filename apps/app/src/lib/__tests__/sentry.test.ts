import type { AnyRouter } from "@tanstack/react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const calls: [string, ...unknown[]][] = [];
const startBrowserSentry = vi.fn(() => ({
  captureException: (...args: unknown[]) => calls.push(["error", ...args]),
  setUser: (...args: unknown[]) => calls.push(["user", ...args]),
  setTag: (...args: unknown[]) => calls.push(["tag", ...args]),
}));
vi.mock("@/lib/sentry-browser", () => ({ startBrowserSentry }));

// Without the compiler the function runs its server half everywhere.
vi.mock("@tanstack/react-start", () => ({
  createIsomorphicFn: () => ({
    server: () => ({ client: <T>(run: T) => run }),
  }),
}));

const router = { isServer: false } as unknown as AnyRouter;
const person = { user: { id: "u1", defaultOrganizationId: "o1" } };
type SentryUser = Parameters<typeof import("@/lib/sentry").setSentryUser>[0];

const load = async () => await import("@/lib/sentry");
const uncaught = (error: Error) =>
  window.dispatchEvent(new ErrorEvent("error", { error }));

// Vitest fails a run for a window error that nothing listens to.
const listen = () => undefined;

describe("Sentry in the browser", () => {
  let idle: (() => void)[];

  beforeEach(() => {
    window.addEventListener("error", listen);
    calls.length = 0;
    idle = [];
    startBrowserSentry.mockClear();
    vi.resetModules();
    vi.stubEnv("DEV", false);
    vi.stubEnv("VITE_SENTRY_DSN", "https://key@sentry.test/1");
    vi.stubGlobal("requestIdleCallback", (run: () => void) => idle.push(run));
  });
  afterEach(() => {
    window.removeEventListener("error", listen);
    vi.unstubAllEnvs();
    vi.unstubAllGlobals();
  });

  it("comes when the page has loaded, with what happened before in order", async () => {
    const sentry = await load();
    sentry.initializeSentry(router);
    sentry.setSentryUser(person as SentryUser);
    expect(startBrowserSentry).not.toHaveBeenCalled();

    for (const run of idle) {
      run();
    }

    await vi.waitFor(() => expect(startBrowserSentry).toHaveBeenCalledTimes(1));
    await vi.waitFor(() => expect(calls).toHaveLength(2));
    expect(calls).toEqual([
      ["user", { id: "u1", organization_id: "o1" }],
      ["tag", "organization_id", "o1"],
    ]);
  });

  it("comes at once for an error that nothing caught, and reports it once", async () => {
    const sentry = await load();
    sentry.initializeSentry(router);
    const early = new Error("early");

    uncaught(early);

    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]).toEqual([
      "error",
      early,
      {
        mechanism: {
          handled: false,
          type: "auto.browser.global_handlers.onerror",
        },
      },
    ]);
    // The SDK listens by itself from here, so a second report would be a double.
    uncaught(new Error("late"));
    expect(calls).toHaveLength(1);
  });

  it("reports an error that the page caught before the SDK was there", async () => {
    const sentry = await load();
    sentry.initializeSentry(router);

    sentry.captureException(new Error("caught"), {
      tags: { location: "query" },
    });

    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]?.[2]).toEqual({ tags: { location: "query" } });
  });

  it("is never downloaded without an address to report to", async () => {
    vi.stubEnv("VITE_SENTRY_DSN", "");
    const sentry = await load();
    sentry.initializeSentry(router);

    sentry.captureException(new Error("caught"));
    uncaught(new Error("early"));

    expect(idle).toHaveLength(0);
    expect(startBrowserSentry).not.toHaveBeenCalled();
  });
});
