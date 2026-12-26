import { QueryClient } from "@tanstack/react-query";
import { isNotFound } from "@tanstack/react-router";
import { APIError } from "better-auth/api";
import { afterEach, describe, expect, it, vi } from "vitest";
import { apiErrorStatus, apiFailureMessage } from "@/lib/api-error-status";
import { deleteBackendProjects } from "@/lib/delete-backend-projects.server";
import { publicId } from "@/lib/public-id";
import { queryRetryDelay, shouldRetryQuery } from "@/lib/query-retry";
import { Route as jobRoute } from "@/routes/app/jobs/$id";
import { Route as organizationRoute } from "@/routes/app/org/$id";
import { Route as pipelineRoute } from "@/routes/app/pipelines/$id";
import { Route as runRoute } from "@/routes/app/runs/$id";
import { Route as scheduleRoute } from "@/routes/app/schedules/$id";
import { Route as webhookRoute } from "@/routes/app/webhooks/$id";

// A server function runs its handler here. In the browser its failure arrives as
// `new Error(message)` and nothing else, which is how a client navigation sees it.
const wire = vi.hoisted(() => ({ inBrowser: false }));
const auth = vi.hoisted(() => ({ getFullOrganization: vi.fn() }));

vi.mock("@tanstack/react-start", async (original) => ({
  ...(await original<typeof import("@tanstack/react-start")>()),
  createServerFn: () => {
    const builder = {
      validator: () => builder,
      middleware: () => builder,
      handler:
        (run: (args: unknown) => Promise<unknown>) =>
        async (args?: { data?: unknown }) => {
          try {
            return await run({ context: {}, data: args?.data });
          } catch (error) {
            if (wire.inBrowser) {
              throw new Error((error as Error).message);
            }
            throw error;
          }
        },
    };
    return builder;
  },
}));
vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => new Request("http://app.test/"),
  getRequestHeaders: () => new Headers(),
}));
vi.mock("@/lib/auth.server", () => ({
  getAuth: () => ({
    api: {
      getSession: () => ({ user: { id: "user-1" }, session: { id: "s-1" } }),
      getFullOrganization: auth.getFullOrganization,
    },
  }),
  getAuthPool: vi.fn(),
}));
vi.mock("@/middlewares/require-access", () => ({
  requireActiveProjectAccess: vi.fn(),
  requireProjectAccess: vi.fn(),
}));
vi.mock("@/lib/session-token.server", () => ({
  issueSessionToken: async () => "session-token",
}));

const ENTITY_UUID = "0190c7b2-0000-7000-8000-00000000dead";
/** What follows the prefix in the id of that entity. */
const ENTITY_SUFFIX = publicId("run", ENTITY_UUID).slice("run_".length);

type Answer = { status?: number; body?: unknown; after?: number };

/** Answers every API request as `answer` says for its path. */
const stubApi = (answer: (path: string) => Answer) => {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: string | URL | Request) => {
      const url = new URL(input instanceof Request ? input.url : input);
      const { status = 200, body = {}, after = 0 } = answer(url.pathname);
      await new Promise((resolve) => setTimeout(resolve, after));
      return new Response(JSON.stringify(body), { status });
    })
  );
};

const load = (
  route: { options: { loader?: unknown; params?: unknown } },
  address: string
) => {
  // The router reads the address with this before it calls the loader.
  const { parse } = (route.options.params ?? {}) as {
    parse?: (params: { id: string }) => { id: string };
  };
  const params = parse?.({ id: address }) ?? { id: address };
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: shouldRetryQuery, retryDelay: 1 } },
  });
  const loader = route.options.loader as (args: unknown) => Promise<unknown>;
  const outcome = loader({
    context: { session: {}, queryClient },
    params,
  }).then(
    () => "loaded",
    (error: unknown) => (isNotFound(error) ? "not found" : String(error))
  );
  return { outcome, queryClient };
};

const pendingQueries = (queryClient: QueryClient) =>
  queryClient
    .getQueryCache()
    .getAll()
    .filter((query) => query.state.status === "pending")
    .map((query) => query.queryHash);

const pages = [
  {
    name: "job",
    prefix: "job",
    route: jobRoute,
    entity: /^\/v2\/jobs\/[^/]+$/,
  },
  {
    name: "pipeline",
    prefix: "pipe",
    route: pipelineRoute,
    entity: /^\/v2\/pipelines\/[^/]+$/,
  },
  {
    name: "run",
    prefix: "run",
    route: runRoute,
    entity: /^\/v2\/runs\/[^/]+$/,
  },
  {
    name: "schedule",
    prefix: "sched",
    route: scheduleRoute,
    entity: /^\/v2\/schedules\/[^/]+$/,
  },
  {
    name: "webhook",
    prefix: "whsub",
    route: webhookRoute,
    entity: /^\/v2\/webhook-subscriptions\/[^/]+$/,
  },
];

const arrivals = [
  { on: "a full load", inBrowser: false },
  { on: "a client navigation", inBrowser: true },
];

const orders = [
  { when: "first", entityAfter: 0, restAfter: 15 },
  { when: "last", entityAfter: 15, restAfter: 0 },
];

afterEach(() => {
  wire.inBrowser = false;
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe.each(pages)("the $name detail loader", ({ prefix, route, entity }) => {
  const id = `${prefix}_${ENTITY_SUFFIX}`;

  describe.each(arrivals)("on $on", ({ inBrowser }) => {
    it.each(
      orders
    )("REST-264 is not found, with nothing left pending, when the missing entity answers $when", async ({
      entityAfter,
      restAfter,
    }) => {
      wire.inBrowser = inBrowser;
      stubApi((path) =>
        entity.test(path)
          ? { status: 404, after: entityAfter }
          : { status: 400, after: restAfter }
      );

      const { outcome, queryClient } = load(route, id);

      expect(await outcome).toBe("not found");
      expect(pendingQueries(queryClient)).toEqual([]);
    });
  });

  it("REST-264 is not found for an id that cannot be put in an API path", async () => {
    wire.inBrowser = true;
    stubApi(() => ({ status: 200 }));

    expect(await load(route, "..").outcome).toBe("not found");
  });

  it("REST-265 shows a refusal as an error", async () => {
    stubApi((path) => (entity.test(path) ? { status: 403 } : {}));

    expect(await load(route, id).outcome).toContain("(403)");
  });
});

describe.each([
  { name: "job", prefix: "job", route: jobRoute, related: /\/health$/ },
  {
    name: "pipeline",
    prefix: "pipe",
    route: pipelineRoute,
    related: /\/runs$/,
  },
])("the $name detail loader of an entity that is there", ({
  prefix,
  route,
  related,
}) => {
  const id = `${prefix}_${ENTITY_SUFFIX}`;

  it("REST-266 shows a failing related request as an error", async () => {
    stubApi((path) =>
      related.test(path) ? { status: 409 } : { body: { data: [] } }
    );

    expect(await load(route, id).outcome).toContain("(409)");
  });

  it("REST-290 shows a 404 of a related request as an error, not as not found", async () => {
    stubApi((path) =>
      related.test(path) ? { status: 404 } : { body: { data: [] } }
    );

    expect(await load(route, id).outcome).toContain("(404)");
  });
});

describe("the organization detail loader", () => {
  it.each([
    ["BAD_REQUEST", "ORGANIZATION_NOT_FOUND"],
    ["FORBIDDEN", "USER_IS_NOT_A_MEMBER_OF_THE_ORGANIZATION"],
  ] as const)("REST-267 is not found when the organization answers %s %s", async (status, code) => {
    auth.getFullOrganization.mockRejectedValue(
      new APIError(status, { code, message: code })
    );

    expect(await load(organizationRoute, "garbage").outcome).toBe("not found");
  });

  it("REST-267 shows any other failure as an error", async () => {
    auth.getFullOrganization.mockRejectedValue(
      new APIError("UNAUTHORIZED", { message: "no session" })
    );

    expect(await load(organizationRoute, "garbage").outcome).not.toBe(
      "not found"
    );
  });
});

describe("retrying a failed query", () => {
  it.each([
    new Error("API GET /v2/jobs/x failed (404): gone"),
    new Error("API GET /v2/runs failed (400): bad id"),
    new Error("API path segment cannot be a dot segment"),
  ])("REST-269 does not repeat what cannot answer otherwise: %s", (error) => {
    expect(shouldRetryQuery(0, error)).toBe(false);
  });

  it("REST-269 repeats a server failure three times", () => {
    const failure = new Error("API GET /v2/jobs/x failed (500): boom");

    expect(shouldRetryQuery(2, failure)).toBe(true);
    expect(shouldRetryQuery(3, failure)).toBe(false);
    expect(queryRetryDelay(0, failure)).toBe(1000);
    expect(queryRetryDelay(2, failure)).toBe(4000);
  });

  it("REST-496 asks a busy API again twice, after the wait it named", () => {
    const busy = new Error(
      apiFailureMessage("GET", "/v2/analytics/top-costs", 429, "busy", "2")
    );

    expect(shouldRetryQuery(0, busy)).toBe(true);
    expect(shouldRetryQuery(1, busy)).toBe(true);
    expect(shouldRetryQuery(2, busy)).toBe(false);
    expect(queryRetryDelay(1, busy)).toBe(2000);
  });

  it.each([
    ["names no wait", null],
    ["names a date", "Wed, 21 Oct 2026 07:28:00 GMT"],
    ["asks for a longer wait than a page is worth", "30"],
  ])("REST-496 does not repeat a 429 that %s", (_, retryAfter) => {
    const refused = new Error(
      apiFailureMessage("GET", "/v2/runs", 429, "over quota", retryAfter)
    );

    expect(apiErrorStatus(refused)).toBe(429);
    expect(shouldRetryQuery(0, refused)).toBe(false);
  });

  it("REST-496 reads the wait only from what the client wrote", () => {
    const quoted = new Error(
      "API GET /v2/x failed (429): API GET /v2/y failed (429, retry after 1 s): "
    );

    expect(shouldRetryQuery(0, quoted)).toBe(false);
  });
});

describe("deleting the backend projects of an organization", () => {
  it("REST-268 passes over a project that is already gone", async () => {
    stubApi((path) => (path.endsWith("/gone") ? { status: 404 } : {}));

    await expect(
      deleteBackendProjects(["gone", "there"])
    ).resolves.toBeUndefined();
    expect(fetch).toHaveBeenCalledTimes(2);
  });

  it("REST-268 stops at a failure whose text only mentions a 404", async () => {
    stubApi(() => ({ status: 500, body: { error: "upstream said (404)" } }));

    await expect(deleteBackendProjects(["there"])).rejects.toThrow(
      "failed (500)"
    );
  });
});

describe.each(pages)("an address of a $name page", ({ prefix, route }) => {
  const id = `${prefix}_${ENTITY_SUFFIX}`;

  it.each([
    "garbage",
    "run_01jx",
    `${id}0`,
    `org_${ENTITY_SUFFIX}`,
    "2f9a2c0e-5a43-4c1c-9b1e-2f6b7d0c9a11",
  ])("REST-464 with %s, which is no id of its kind, is not found without a request", async (text) => {
    stubApi(() => ({ status: 400 }));

    expect(await load(route, text).outcome).toBe("not found");
    expect(fetch).not.toHaveBeenCalled();
  });

  it.each([
    ENTITY_UUID,
    ENTITY_UUID.toUpperCase(),
    id,
  ])("REST-464 with %s asks the API for the prefixed id", async (text) => {
    const asked: string[] = [];
    stubApi((path) => {
      asked.push(path);
      return { status: 404 };
    });

    expect(await load(route, text).outcome).toBe("not found");
    expect(asked[0]).toContain(`/${id}`);
  });
});
