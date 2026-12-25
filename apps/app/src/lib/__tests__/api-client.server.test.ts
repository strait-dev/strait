import { Effect } from "effect";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ApiClientError,
  apiPathSegment,
  apiRequest,
  apiRequestEffect,
  fillApiPath,
} from "@/lib/api-client.server";

vi.mock("@tanstack/react-start/server", () => ({
  getRequest: () => new Request("http://app.test/"),
  getRequestHeaders: () => new Headers(),
}));

vi.mock("@/lib/auth.server", () => ({
  getAuth: async () => ({
    api: {
      getSession: async () => ({
        user: { id: "user-1", activeProjectId: "project-1" },
        session: { activeOrganizationId: "org-1" },
      }),
    },
  }),
}));

vi.mock("@/lib/session-token.server", () => ({
  issueSessionToken: async () => "session-token",
}));

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("apiPathSegment", () => {
  it("encodes safe path parameters", () => {
    expect(fillApiPath("/v2/jobs/{job_id}/health", { job_id: "job:123" })).toBe(
      "/v2/jobs/job%3A123/health"
    );
  });

  it("rejects a path whose value is missing", () => {
    expect(() => fillApiPath("/v2/jobs/{job_id}")).toThrow("cannot be empty");
  });

  it("rejects route-control characters", () => {
    expect(() => apiPathSegment("../api-keys")).toThrow(
      "route-control characters"
    );
    expect(() => apiPathSegment("run/123")).toThrow("route-control characters");
    expect(() => apiPathSegment("run?x=1")).toThrow("route-control characters");
    expect(() => apiPathSegment("run#frag")).toThrow(
      "route-control characters"
    );
  });

  it("rejects encoded traversal and separator bytes", () => {
    expect(() => apiPathSegment("run%2f123")).toThrow(
      "encoded route-control bytes"
    );
    expect(() => apiPathSegment("%2e%2e")).toThrow(
      "encoded route-control bytes"
    );
  });
});

describe("apiRequest path validation", () => {
  it.each([
    "abc?x=1",
    "abc#frag",
    "..",
    "../api-keys",
    "%2e%2e",
    "",
  ])("refuses the id %j before fetching", async (id) => {
    const fetchSpy = vi.fn();
    vi.stubGlobal("fetch", fetchSpy);

    const result = await Effect.runPromiseExit(
      apiRequestEffect("GET", "/v2/jobs/{job_id}", { path: { job_id: id } })
    );

    expect(result._tag).toBe("Failure");
    if (result._tag === "Failure") {
      const { error } = result.cause as unknown as { error: ApiClientError };
      expect(error).toBeInstanceOf(ApiClientError);
      expect(error.reason).toBe("invalid_path");
    }
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("sends the query without what is empty, and a list as its name once for each value", async () => {
    const fetchSpy = vi.fn().mockResolvedValue(Response.json({}));
    vi.stubGlobal("fetch", fetchSpy);

    await apiRequest("GET", "/v2/runs", {
      query: {
        limit: 20,
        cursor: undefined,
        target_id: "",
        statuses: ["failed", "timed_out"],
      },
    });

    expect(fetchSpy.mock.calls[0]?.[0]).toBe(
      "http://localhost:8080/v2/runs?limit=20&statuses=failed&statuses=timed_out"
    );
  });

  it("gives a list that came as null as an empty one", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(Response.json({ data: null, has_more: false }))
    );

    await expect(apiRequest("GET", "/v2/jobs")).resolves.toEqual({
      data: [],
      has_more: false,
    });
  });

  it("sends active project ID but never falls back to active organization ID", async () => {
    const fetchSpy = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({ ok: true }),
    });
    vi.stubGlobal("fetch", fetchSpy);

    await apiRequest("GET", "/v2/jobs");

    expect(fetchSpy).toHaveBeenCalledWith(
      "http://localhost:8080/v2/jobs",
      expect.objectContaining({
        headers: expect.objectContaining({
          Authorization: "Bearer session-token",
          "X-Project-Id": "project-1",
        }),
      })
    );
  });

  it("can override the project ID for target-project operations", async () => {
    const fetchSpy = vi.fn().mockResolvedValue({
      ok: true,
      status: 204,
    });
    vi.stubGlobal("fetch", fetchSpy);

    await apiRequest("DELETE", "/v2/projects/{project_id}", {
      path: { project_id: "project-2" },
      projectId: "project-2",
    });

    expect(fetchSpy).toHaveBeenCalledWith(
      "http://localhost:8080/v2/projects/project-2",
      expect.objectContaining({
        headers: expect.objectContaining({
          "X-Project-Id": "project-2",
        }),
      })
    );
  });

  it("preserves legacy Promise error messages for failed API responses", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(JSON.stringify({ message: "job is in use" }), {
          status: 409,
        })
      )
    );

    await expect(
      apiRequest("GET", "/v2/jobs/{job_id}", { path: { job_id: "job-1" } })
    ).rejects.toThrow("API GET /v2/jobs/job-1 failed (409): job is in use");
  });

  it("REST-496 carries the Retry-After of a busy API in the message", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(JSON.stringify({ message: "busy" }), {
          status: 429,
          headers: { "Retry-After": "2" },
        })
      )
    );

    await expect(
      apiRequest("GET", "/v2/analytics/performance")
    ).rejects.toThrow(
      "API GET /v2/analytics/performance failed (429, retry after 2 s): busy"
    );
  });

  it("carries the HTTP status of a failed API response as a typed field", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(JSON.stringify({ message: "not found" }), {
          status: 404,
        })
      )
    );

    const error = await apiRequest("GET", "/v2/jobs/{job_id}", {
      path: { job_id: "job-1" },
    }).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(Error);
    expect(error).toMatchObject({ status: 404 });
  });

  it("sets no status on a failure that is not an HTTP response", async () => {
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("offline")));

    const error = await apiRequest("GET", "/v2/jobs/{job_id}", {
      path: { job_id: "job-1" },
    }).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(Error);
    expect(error).not.toHaveProperty("status");
  });
});
