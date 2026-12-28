import { QueryClient } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { apiKeysQueryOptions } from "@/hooks/api/use-api-keys";
import {
  approvalQueryOptions,
  approvalsQueryOptions,
} from "@/hooks/api/use-approvals";
import { dlqQueryOptions } from "@/hooks/api/use-dlq";
import {
  eventSourcesQueryOptions,
  eventTriggersQueryOptions,
} from "@/hooks/api/use-event-triggers";
import { eventQueryOptions, eventsQueryOptions } from "@/hooks/api/use-events";
import { jobQueryOptions, jobsQueryOptions } from "@/hooks/api/use-jobs";
import { logDrainsQueryOptions } from "@/hooks/api/use-log-drains";
import {
  pipelineQueryOptions,
  pipelinesQueryOptions,
} from "@/hooks/api/use-pipelines";
import {
  runEventsQueryOptions,
  runQueryOptions,
  runStepsQueryOptions,
  runsQueryOptions,
} from "@/hooks/api/use-runs";
import {
  scheduleQueryOptions,
  schedulesQueryOptions,
} from "@/hooks/api/use-schedules";
import { waitsQueryOptions } from "@/hooks/api/use-waits";
import {
  projectWebhookSecretQueryOptions,
  webhookDeliveriesQueryOptions,
  webhookQueryOptions,
  webhooksQueryOptions,
} from "@/hooks/api/use-webhooks";
import { workerSigningSecretQueryOptions } from "@/hooks/api/use-workers";
import { workflowsQueryOptions } from "@/hooks/api/use-workflows";

// A server function runs its handler here, past the middleware.
vi.mock("@tanstack/react-start", async (original) => ({
  ...(await original<typeof import("@tanstack/react-start")>()),
  createServerFn: () => {
    const builder = {
      validator: () => builder,
      middleware: () => builder,
      handler:
        (run: (args: unknown) => Promise<unknown>) =>
        (args?: { data?: unknown }) =>
          run({ context: {}, data: args?.data }),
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
    },
  }),
  getAuthPool: vi.fn(),
}));
vi.mock("@/middlewares/require-access", () => ({
  requireActiveProjectAccess: async () => "project-1",
  requireProjectAccess: vi.fn(),
}));
vi.mock("@/lib/session-token.server", () => ({
  issueSessionToken: async () => "session-token",
}));

const ID = "0190c7b2-0000-7000-8000-00000000beef";
const page = (...rows: unknown[]) => ({ data: rows, has_more: false });

let status = 200;
let body: unknown;
const fetchMock = vi.fn(async (_input: string, _init?: RequestInit) =>
  Response.json(body, { status })
);

beforeEach(() => {
  status = 200;
  body = page();
  fetchMock.mockClear();
  vi.stubGlobal("fetch", fetchMock);
  vi.stubEnv("STRAIT_API_URL", "http://api.test");
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

type Options = Parameters<QueryClient["fetchQuery"]>[0];

const read = (options: unknown) =>
  new QueryClient({ defaultOptions: { queries: { retry: false } } }).fetchQuery(
    options as Options
  );

const called = () => {
  const url = new URL(fetchMock.mock.calls[0]?.[0] ?? "");
  return decodeURIComponent(url.pathname + url.search);
};

describe("REST-148 a smoke call per route family", () => {
  const list = { limit: 20, cursor: "next" };
  it.each([
    ["jobs", jobsQueryOptions(list), "/v2/jobs?limit=20&cursor=next"],
    ["a job", jobQueryOptions(ID), `/v2/jobs/${ID}`],
    [
      "pipelines",
      pipelinesQueryOptions(list),
      "/v2/pipelines?limit=20&cursor=next",
    ],
    ["a pipeline", pipelineQueryOptions(ID), `/v2/pipelines/${ID}`],
    ["workflows", workflowsQueryOptions(), "/v2/workflows"],
    [
      "schedules of a target",
      schedulesQueryOptions({ target_id: ID, kind: "workflow" }),
      `/v2/schedules?target_id=${ID}&kind=workflow`,
    ],
    ["a schedule", scheduleQueryOptions(ID), `/v2/schedules/${ID}`],
    ["a run", runQueryOptions(ID), `/v2/runs/${ID}`],
    ["events of a run", runEventsQueryOptions(ID), `/v2/runs/${ID}/events`],
    ["steps of a run", runStepsQueryOptions(ID), `/v2/runs/${ID}/steps`],
    [
      "dead letters",
      dlqQueryOptions(list),
      "/v2/dead-letters?limit=20&cursor=next",
    ],
    ["events", eventsQueryOptions(list), "/v2/events?limit=20&cursor=next"],
    ["an event", eventQueryOptions(ID), `/v2/events/${ID}`],
    ["waits", waitsQueryOptions(list), "/v2/waits?limit=20&cursor=next"],
    ["event sources", eventSourcesQueryOptions(), "/v2/event-sources"],
    ["event triggers", eventTriggersQueryOptions(), "/v2/event-triggers"],
    ["webhooks", webhooksQueryOptions(), "/v2/webhook-subscriptions"],
    ["a webhook", webhookQueryOptions(ID), `/v2/webhook-subscriptions/${ID}`],
    [
      "deliveries of a webhook",
      webhookDeliveriesQueryOptions(ID),
      `/v2/webhook-deliveries?subscription_id=${ID}`,
    ],
    [
      "runs of a schedule",
      runsQueryOptions({ schedule_id: ID }),
      `/v2/runs?schedule_id=${ID}`,
    ],
    [
      "the webhook secret",
      projectWebhookSecretQueryOptions(),
      "/v2/settings/webhook-secret",
    ],
    [
      "the signing secret of workers without an environment",
      workerSigningSecretQueryOptions(""),
      "/v2/settings/worker-signing-secret",
    ],
    [
      "the signing secret of the workers of an environment",
      workerSigningSecretQueryOptions(ID),
      `/v2/settings/worker-signing-secret?environment=${ID}`,
    ],
    ["log drains", logDrainsQueryOptions(), "/v2/log-drains"],
    ["API keys", apiKeysQueryOptions(list), "/v2/api-keys"],
    ["approvals", approvalsQueryOptions({}), "/v2/approvals"],
    ["an approval", approvalQueryOptions(ID), `/v2/approvals/${ID}`],
  ])("reads %s", async (_, options, path) => {
    await read(options);

    expect(called().startsWith(path)).toBe(true);
    expect(fetchMock.mock.calls[0]?.[1]?.method).toBe("GET");
    expect(
      new Headers(fetchMock.mock.calls[0]?.[1]?.headers).get("Authorization")
    ).toBe("Bearer session-token");
  });

  it("gives the page the rows and the next cursor as the API sends them", async () => {
    body = { data: [{ id: ID }], has_more: true, next_cursor: "more" };

    expect(await read(jobsQueryOptions(list))).toEqual(body);
  });
});

describe("the list of runs", () => {
  it("asks for the filters of the page by their v2 names", async () => {
    await read(
      runsQueryOptions({
        kind: "pipeline",
        target_id: ID,
        top_level: true,
        statuses: ["failed", "timed_out"],
        limit: 20,
      })
    );

    const sent = [...new URL(`http://api.test${called()}`).searchParams];
    expect(sent.sort()).toEqual([
      ["kind", "pipeline"],
      ["limit", "20"],
      ["statuses", "failed"],
      ["statuses", "timed_out"],
      ["target_id", ID],
      ["top_level", "true"],
    ]);
  });
});

describe("secrets", () => {
  it("reads a secret that was never made as none", async () => {
    status = 404;
    body = { error: { code: "not_found", message: "no secret" } };

    expect(await read(projectWebhookSecretQueryOptions())).toBeNull();
    expect(await read(workerSigningSecretQueryOptions(ID))).toBeNull();
  });

  it("never gives the page how a log drain signs in", async () => {
    body = page({ id: ID, auth_config: { token: "s3cret" } });

    expect(JSON.stringify(await read(logDrainsQueryOptions()))).not.toContain(
      "s3cret"
    );
  });

  it("reads the steps of a run page by page, and stops after five", async () => {
    body = { data: [{ id: ID }], has_more: true, next_cursor: "more" };

    expect(await read(runStepsQueryOptions(ID))).toEqual({
      data: Array.from({ length: 5 }, () => ({ id: ID })),
      has_more: true,
      next_cursor: "more",
    });
    expect(fetchMock).toHaveBeenCalledTimes(5);
    expect(String(fetchMock.mock.calls[1]?.[0])).toContain("cursor=more");
  });
});
