import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";
import { isNotFound } from "@tanstack/react-router";
import { afterEach, describe, expect, it, vi } from "vitest";
import { apiRequest } from "@/lib/api-client.server";
import { isMissingEntityError, loadOrNotFound } from "@/lib/missing-entity";

vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => new Request("http://app.test/"),
  getRequestHeaders: () => new Headers(),
}));
vi.mock("@/lib/auth.server", () => ({
  getAuth: () => ({
    api: {
      getSession: () => ({ user: { id: "user-1" }, session: { id: "s-1" } }),
    },
  }),
}));
vi.mock("@/lib/session-token.server", () => ({
  issueSessionToken: async () => "session-token",
}));

/**
 * Sends an error the way TanStack Start sends a failed server function's: the
 * seroval and the plugins installed beside the router write it on the server
 * and read it in the browser.
 */
const crossServerFunctionBoundary = async (error: unknown) => {
  const here = createRequire(import.meta.url);
  const routerCore = createRequire(
    here.resolve("@tanstack/react-router/package.json")
  ).resolve("@tanstack/router-core");
  const seroval = createRequire(routerCore).resolve("seroval");
  const { defaultSerovalPlugins: plugins } = await import(
    /* @vite-ignore */ pathToFileURL(routerCore).href
  );
  const { toCrossJSONAsync, fromCrossJSON } = await import(
    /* @vite-ignore */ pathToFileURL(seroval).href
  );

  const wire = JSON.stringify(
    await toCrossJSONAsync(error, { plugins, refs: new Map() })
  );
  return fromCrossJSON(JSON.parse(wire), { plugins, refs: new Map() });
};

const failedRequest = async (status: number, body: string) => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(body, { status }))
  );
  return await apiRequest("GET", "/v2/runs/{run_id}", {
    path: { run_id: "nope" },
  }).catch((error: unknown) => error);
};

describe("a failed API request in the browser", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("REST-232 a 404 is still a missing entity after the server function boundary", async () => {
    const error = await failedRequest(404, '{"error":"run not found"}');
    const received = await crossServerFunctionBoundary(error);

    expect(received).toBeInstanceOf(Error);
    expect(received).not.toHaveProperty("status");
    expect(isMissingEntityError(received)).toBe(true);
    const thrown = await loadOrNotFound(() => Promise.reject(received)).catch(
      (caught: unknown) => caught
    );
    expect(isNotFound(thrown)).toBe(true);
  });

  it.each([
    400, 403, 500,
  ])("REST-232 a %i is not a missing entity, whatever its detail says", async (status) => {
    const error = await failedRequest(
      status,
      '{"error":"API GET /v2/runs/x failed (404): quoted"}'
    );
    const received = await crossServerFunctionBoundary(error);

    expect(isMissingEntityError(received)).toBe(false);
  });

  it("REST-232 an id the dashboard refuses to put in a path names no entity", async () => {
    const error = await apiRequest("GET", "/v2/runs/{run_id}", {
      path: { run_id: "a/b" },
    }).catch((caught: unknown) => caught);

    expect(isMissingEntityError(await crossServerFunctionBoundary(error))).toBe(
      true
    );
  });
});
