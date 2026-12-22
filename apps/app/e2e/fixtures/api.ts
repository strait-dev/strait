import { Client, type QueryResult, type QueryResultRow } from "pg";
import { publicId } from "../../src/lib/public-id";
import { databaseId, newUuid } from "../support/ids";
import { readRunContext } from "../support/run-context";

const defaultApiUrl = "http://localhost:8080";
const internalSecretHeader = "X-Internal-Secret";
const fallbackJobEndpointUrl = "http://127.0.0.1:0/success";

type Database = {
  query: <Row extends QueryResultRow>(
    sql: string,
    values?: unknown[]
  ) => Promise<QueryResult<Row>>;
};

type ProjectContext = {
  projectId?: string;
  orgId?: string;
  fakeEndpointUrl?: string;
};

/** A run that waits for an event. */
type Wait = {
  id: string;
  event_key: string;
  source_type: string;
  pipeline_run_id?: string;
  status: string;
  request_payload?: unknown;
  response_payload?: unknown;
};

type WebhookDelivery = {
  id: string;
  subscription_id?: string;
  webhook_url?: string;
  status: string;
  attempts: number;
  max_attempts?: number;
  last_status_code?: number;
  last_error?: string;
  created_at?: string;
};

type PipelineRun = {
  id: string;
  target: { kind: string; id: string; version_id?: string };
  status: string;
  triggered_by?: string;
  created_at?: string;
};

type PipelineStepRun = {
  id: string;
  step_ref: string;
  status: string;
  pipeline?: { job_run_id?: string };
  error?: string;
};

type Worker = {
  id: string;
  project_id: string;
  queue_name: string;
  status: string;
};

type ApiKey = {
  id: string;
  name: string;
  key_prefix?: string;
  scopes?: string[];
};

type FakeEndpointRequest = {
  id: string;
  method: string;
  path: string;
  query: Record<string, string>;
  headers: Record<string, string | string[] | undefined>;
  body: unknown;
  received_at: string;
};

type RawApiResponse<T = unknown> = {
  ok: boolean;
  status: number;
  body: T | string | null;
  text: string;
  /** Seconds the server asked the caller to wait, from the Retry-After header. */
  retryAfterSeconds?: number;
};

const MAX_THROTTLE_RETRIES = 5;
// Per-route limits count in one-minute windows, so the wait a shed request
// names can be most of a minute.
const MAX_THROTTLE_WAIT_SECONDS = 60;

/**
 * Milliseconds a throttled response asks the caller to wait. The Retry-After
 * header wins, then the retry_after_seconds detail of a database shed, and one
 * second when the response names no wait.
 */
function throttleWaitMs(response: RawApiResponse) {
  const fromBody = /retry_after_seconds=(\d+)/.exec(response.text)?.[1];
  const seconds = response.retryAfterSeconds ?? Number(fromBody ?? 1);
  return Math.min(Math.max(seconds, 1), MAX_THROTTLE_WAIT_SECONDS) * 1000;
}

/** API helper for seeding and cleaning up test data via the Go backend. */
type Schedule = {
  id: string;
  name: string;
  cron: string;
  target: { kind: string; id: string };
  paused_at: string | null;
  pause_reason?: string;
};

export class ApiHelper {
  private readonly baseUrl: string;
  private readonly secret: string;
  private projectId: string | null = null;
  private readonly orgId: string | null = null;
  private readonly fakeEndpointUrl: string | null = null;

  constructor() {
    this.baseUrl = process.env.STRAIT_API_URL ?? defaultApiUrl;
    this.secret = process.env.INTERNAL_SECRET ?? "";

    const ctx = readProjectContext();
    if (ctx?.projectId) {
      this.projectId = ctx.projectId;
    }
    if (ctx?.orgId) {
      this.orgId = ctx.orgId;
    }
    if (ctx?.fakeEndpointUrl) {
      this.fakeEndpointUrl = ctx.fakeEndpointUrl;
    }
  }

  setProjectId(id: string) {
    this.projectId = id;
  }

  getProjectId() {
    if (!this.projectId) {
      throw new Error(
        "No project ID found. Ensure global setup created playwright/.auth/project.json"
      );
    }
    return this.projectId;
  }

  getOrgId() {
    if (!this.orgId) {
      throw new Error(
        "No organization ID found. Ensure global setup created playwright/.auth/project.json"
      );
    }
    return this.orgId;
  }

  getFakeEndpointUrl() {
    if (!this.fakeEndpointUrl) {
      throw new Error(
        "No fake endpoint URL found. Ensure global setup created playwright/.auth/project.json"
      );
    }
    return this.fakeEndpointUrl;
  }

  fakeEndpoint(path = "/success") {
    const base = this.fakeEndpointUrl ?? process.env.E2E_FAKE_ENDPOINT_URL;
    return base ? `${base}${path}` : fallbackJobEndpointUrl;
  }

  // shownURL is how the API returns a stored outbound URL: scheme and host
  // only, since a path or query can carry a secret.
  shownURL(url: string) {
    const { protocol, host } = new URL(url);
    return `${protocol}//${host}`;
  }

  async listFakeEndpointRequests(params?: { name?: string }) {
    const url = new URL(`${this.getFakeEndpointUrl()}/requests`);
    if (params?.name) {
      url.searchParams.set("name", params.name);
    }
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(
        `Fake endpoint request log failed (${response.status}): ${await response.text()}`
      );
    }
    return (await response.json()) as { data: FakeEndpointRequest[] };
  }

  async clearFakeEndpointRequests() {
    await fetch(`${this.getFakeEndpointUrl()}/requests`, { method: "DELETE" });
  }

  health() {
    return this.request<{ status?: string; ok?: boolean }>("GET", "/health");
  }

  listProjects() {
    return this.request<{ data?: Array<{ id: string; name: string }> }>(
      "GET",
      "/v2/projects"
    );
  }

  createProject(data: { organization_id: string; name: string }) {
    return this.request<{ id: string; name: string }>(
      "POST",
      "/v2/projects",
      data
    );
  }

  deleteProject(id: string) {
    return this.request("DELETE", `/v2/projects/${id}`);
  }

  async request<T = unknown>(
    method: string,
    path: string,
    body?: unknown
  ): Promise<T> {
    let response = await this.requestRaw<T>(method, path, body);

    // The server sheds load with a 429 and names the wait in retry_after_seconds;
    // a seeding or cleanup call that is shed should wait and try again.
    for (
      let attempt = 1;
      attempt <= MAX_THROTTLE_RETRIES && response.status === 429;
      attempt += 1
    ) {
      await new Promise((resolve) =>
        setTimeout(resolve, throttleWaitMs(response))
      );
      response = await this.requestRaw<T>(method, path, body);
    }

    if (!response.ok) {
      throw new Error(
        `API ${method} ${path} failed (${response.status}): ${response.text}`
      );
    }

    return response.body as T;
  }

  /** Make an API request without throwing so tests can assert error status. */
  async requestRaw<T = unknown>(
    method: string,
    path: string,
    body?: unknown
  ): Promise<RawApiResponse<T>> {
    const headers: Record<string, string> = {
      [internalSecretHeader]: this.secret,
      "Content-Type": "application/json",
    };

    if (this.projectId) {
      headers["X-Project-Id"] = this.projectId;
    }

    const response = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: body ? JSON.stringify(body) : undefined,
    });

    const text = await response.text();
    const retryAfter = Number(response.headers.get("Retry-After"));
    const base = {
      ok: response.ok,
      status: response.status,
      text,
      retryAfterSeconds:
        Number.isFinite(retryAfter) && retryAfter > 0 ? retryAfter : undefined,
    };

    if (response.status === 204) {
      return { ...base, body: {} as T };
    }

    if (!text) {
      return { ...base, body: null };
    }

    try {
      return { ...base, body: JSON.parse(text) as T };
    } catch {
      return { ...base, body: text };
    }
  }

  /** The newest of a list. The API has no search, so a name is looked for here. */
  private async listByName<T extends { name: string }>(
    path: string,
    search = ""
  ) {
    const page = await this.request<{ data: T[] }>("GET", `${path}?limit=100`);
    return { data: page.data.filter((item) => item.name.includes(search)) };
  }

  // Jobs
  listJobs(params?: { search?: string }) {
    return this.listByName<{ id: string; name: string; enabled: boolean }>(
      "/v2/jobs",
      params?.search
    );
  }

  createJob(data: {
    name: string;
    slug?: string;
    endpoint_url?: string;
    description?: string;
    max_attempts?: number;
    timeout_secs?: number;
    retry_strategy?: string;
    retry_delays_secs?: number[];
    enabled?: boolean;
    dispatch_mode?: "http" | "worker";
    queue_name?: string;
  }) {
    return this.request<{ id: string; name: string }>("POST", "/v2/jobs", {
      project_id: this.getProjectId(),
      slug: data.slug ?? slugFromName(data.name),
      ...data,
    });
  }

  getJob(id: string) {
    return this.request<{
      id: string;
      name: string;
      description?: string;
      endpoint_url?: string;
      max_attempts: number;
      timeout_secs: number;
      retry_strategy?: string;
      dispatch_mode?: string;
      queue?: string;
      enabled: boolean;
      paused_at?: string;
    }>("GET", `/v2/jobs/${id}`);
  }

  /** Update job fields through the same API path the dashboard depends on. */
  updateJob(
    id: string,
    data: {
      name?: string;
      description?: string;
      endpoint_url?: string;
      max_attempts?: number;
      timeout_secs?: number;
      retry_strategy?: string;
      dispatch_mode?: "http" | "worker";
      queue_name?: string;
      enabled?: boolean;
    }
  ) {
    return this.request<{ id: string; name: string; enabled: boolean }>(
      "PATCH",
      `/v2/jobs/${id}`,
      data
    );
  }

  triggerJob(id: string, payload?: unknown) {
    return this.request<{ id: string; status: string }>(
      "POST",
      `/v2/jobs/${id}/trigger`,
      { payload }
    );
  }

  deleteJob(id: string) {
    return this.request("DELETE", `/v2/jobs/${id}`);
  }

  pauseJob(id: string) {
    return this.request("POST", `/v2/jobs/${id}/pause`);
  }

  resumeJob(id: string) {
    return this.request("POST", `/v2/jobs/${id}/resume`);
  }

  /** Create a job and immediately trigger it. Returns both IDs. */
  async createJobAndTrigger(name: string) {
    const job = await this.createJob({
      name,
      endpoint_url: this.fakeEndpoint(),
    });
    const run = await this.triggerJob(job.id);
    return { jobId: job.id, runId: run.id };
  }

  // Runs
  getRun(id: string) {
    return this.request<{
      id: string;
      job_id: string;
      status: string;
      triggered_by: string;
      attempt?: number;
      error?: string;
    }>("GET", `/v2/runs/${id}`);
  }

  getRunEvents(runId: string) {
    return this.request<{ data: Array<{ id: string; type: string }> }>(
      "GET",
      `/v2/runs/${runId}/events`
    );
  }

  /** Lists the project's runs, newest first, optionally those of one target. */
  listRuns(params?: { target_id?: string; limit?: number; status?: string }) {
    const query = new URLSearchParams();
    if (params?.target_id) {
      query.set("target_id", params.target_id);
    }
    if (params?.limit) {
      query.set("limit", String(params.limit));
    }
    if (params?.status) {
      query.set("status", params.status);
    }
    const qs = query.toString();
    return this.request<{
      data: Array<{ id: string; status: string }>;
    }>("GET", `/v2/runs${qs ? `?${qs}` : ""}`);
  }

  getStats() {
    return this.request<{
      queued: number;
      running: number;
      scheduled: number;
    }>("GET", "/v2/stats");
  }

  getAnalytics(periodHours = 24) {
    return this.request<{
      throughput: Record<string, number>;
      health_summary: Record<string, number>;
      slowest_jobs: Record<string, unknown>[];
    }>(
      "GET",
      `/v2/analytics/performance?period_hours=${encodeURIComponent(periodHours)}`
    );
  }

  cancelRun(id: string) {
    return this.request("POST", `/v2/runs/${id}/cancel`);
  }

  async deleteRunsForJob(jobId: string) {
    await this.withDatabase(async (client) => {
      await client.query("DELETE FROM runs WHERE definition_id = $1", [jobId]);
    });
  }

  replayRun(runId: string) {
    return this.request<{ id: string }>("POST", `/v2/runs/${runId}/replay`, {
      from: "start",
    });
  }

  /** Poll until a run reaches a terminal status or timeout. */
  async waitForRunStatus(
    runId: string,
    targetStatuses: string[],
    timeoutMs = 30_000
  ) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const run = await this.getRun(runId);
      if (targetStatuses.includes(run.status)) {
        return run;
      }
      await new Promise((r) => setTimeout(r, 1000));
    }
    throw new Error(
      `Run ${runId} did not reach ${targetStatuses.join("/")} within ${timeoutMs}ms`
    );
  }

  // Schedules
  createSchedule(data: {
    name: string;
    cron: string;
    target: { kind: "job" | "pipeline" | "workflow"; id: string };
    payload?: unknown;
  }) {
    return this.request<Schedule>("POST", "/v2/schedules", {
      timezone: "",
      overlap_policy: "allow",
      ...data,
    });
  }

  getSchedule(id: string) {
    return this.request<Schedule>("GET", `/v2/schedules/${id}`);
  }

  listSchedules(targetId: string) {
    return this.request<{ data: Schedule[] }>(
      "GET",
      `/v2/schedules?target_id=${targetId}`
    );
  }

  deleteSchedule(id: string) {
    return this.request("DELETE", `/v2/schedules/${id}`);
  }

  // Workers
  listWorkers(params?: { limit?: number }) {
    const query = new URLSearchParams();
    if (params?.limit) {
      query.set("limit", String(params.limit));
    }
    const qs = query.toString();
    return this.request<{ data: Worker[] }>(
      "GET",
      `/v2/workers${qs ? `?${qs}` : ""}`
    );
  }

  // Webhooks
  async createWebhook(data: {
    webhook_url: string;
    event_types: string[];
    kinds?: string[];
  }) {
    const result = await this.request<{
      id?: string;
      subscription?: { id: string };
    }>("POST", "/v2/webhook-subscriptions", {
      project_id: this.getProjectId(),
      ...data,
    });
    return { id: result.id ?? result.subscription?.id ?? "" };
  }

  deleteWebhook(id: string) {
    return this.request("DELETE", `/v2/webhook-subscriptions/${id}`);
  }

  listWebhooks() {
    return this.request<{
      data: Array<{ id: string; webhook_url: string; enabled: boolean }>;
    }>("GET", "/v2/webhook-subscriptions");
  }

  listWebhookDeliveries(params?: {
    limit?: number;
    cursor?: string;
    status?: string;
  }) {
    const query = new URLSearchParams();
    if (params?.limit) {
      query.set("limit", String(params.limit));
    }
    if (params?.cursor) {
      query.set("cursor", params.cursor);
    }
    if (params?.status) {
      query.set("status", params.status);
    }
    const qs = query.toString();
    return this.request<{ data: WebhookDelivery[] }>(
      "GET",
      `/v2/webhook-deliveries${qs ? `?${qs}` : ""}`
    );
  }

  /** Seed one webhook delivery for dashboard assertions when no local worker runs the outbox relay. */
  async seedWebhookDelivery(data: {
    subscription_id: string;
    webhook_url: string;
    status: string;
    attempts?: number;
    max_attempts?: number;
    last_status_code?: number;
    last_error?: string;
    next_retry_at?: string | null;
    event_type?: string;
  }): Promise<WebhookDelivery> {
    const id = newUuid();
    const payload = {
      event_type: data.event_type ?? "run.completed",
      seeded_by: "apps-app-e2e",
      subscription_id: data.subscription_id,
    };
    await this.withDatabase(async (client) => {
      await client.query(
        `
          INSERT INTO webhook_deliveries (
            id,
            webhook_url,
            status,
            attempts,
            max_attempts,
            last_status_code,
            last_error,
            next_retry_at,
            delivered_at,
            subscription_id,
            project_id,
            payload,
            payload_size_bytes,
            event_type,
            created_at,
            updated_at
          )
          VALUES (
            $1,
            $2,
            $3,
            $4,
            $5,
            $6,
            $7,
            $8,
            NULL,
            $9,
            $10,
            $11::jsonb,
            octet_length($11::jsonb::text),
            $12,
            NOW(),
            NOW()
          )
        `,
        [
          id,
          data.webhook_url,
          data.status,
          data.attempts ?? 1,
          data.max_attempts ?? 3,
          data.last_status_code ?? null,
          data.last_error ?? null,
          data.next_retry_at ?? null,
          data.subscription_id,
          this.getProjectId(),
          JSON.stringify(payload),
          data.event_type ?? "run.completed",
        ]
      );
    });
    return {
      id: publicId("whd", id),
      subscription_id: data.subscription_id,
      webhook_url: data.webhook_url,
      status: data.status,
      attempts: data.attempts ?? 1,
      max_attempts: data.max_attempts ?? 3,
      last_status_code: data.last_status_code,
      last_error: data.last_error,
    };
  }

  /** Seed a due pending delivery and let the real Go delivery worker process it. */
  seedPendingWebhookDelivery(data: {
    subscription_id: string;
    webhook_url: string;
    event_type?: string;
  }) {
    return this.seedWebhookDelivery({
      subscription_id: data.subscription_id,
      webhook_url: data.webhook_url,
      status: "pending",
      attempts: 0,
      max_attempts: 3,
      next_retry_at: new Date().toISOString(),
      event_type: data.event_type,
    });
  }

  /** Remove a delivery inserted by seedWebhookDelivery. */
  async deleteWebhookDelivery(id: string) {
    await this.withDatabase(async (client) => {
      await client.query("DELETE FROM webhook_deliveries WHERE id = $1", [id]);
    });
  }

  /** Run direct database setup that cannot be produced through the API locally. */
  private async withDatabase<T>(fn: (database: Database) => Promise<T>) {
    const client = new Client({
      connectionString:
        process.env.DATABASE_URL ??
        "postgres://strait:strait@localhost:15432/strait?sslmode=disable",
    });
    await client.connect();
    try {
      // The API gives ids with a prefix, and its database holds UUIDs.
      return await fn({
        query: (sql, values = []) =>
          client.query(
            sql,
            values.map((value) =>
              typeof value === "string" ? databaseId(value) : value
            )
          ),
      });
    } finally {
      await client.end();
    }
  }

  /**
   * Insert a workflow run with its saved steps. Only the code of a customer saves steps, and no such
   * code answers here. Times are in seconds after the run started.
   */
  insertWorkflowRun(run: {
    state: "completed" | "waiting";
    seconds: number;
    steps: {
      name: string;
      kind?: string;
      state?: string;
      from: number;
      to: number;
      attempt?: number;
      nextTry?: number;
      result?: unknown;
      error?: unknown;
    }[];
  }) {
    return this.withDatabase(async (client) => {
      const id = newUuid();
      const [workflow, version] = [newUuid(), newUuid()];
      const project = this.getProjectId();
      await client.query(
        "INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)",
        [workflow, project, `e2e-${workflow}`]
      );
      await client.query(
        `INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name,
           max_attempts, dispatch_mode, queue_name, protocol_version)
         VALUES ($1, $2, $3, 'v1', sha256('v1'::bytea), 'checkout', 3, 'worker', 'default', '1.0')`,
        [version, project, workflow]
      );
      await client.query(
        "UPDATE workflows SET current_version_id = $2 WHERE id = $1",
        [workflow, version]
      );
      await client.query(
        `INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts,
           ready_generation, dispatch_mode, started_at, finished_at)
         VALUES ($1, $2, 'workflow', $3, $4, $5, 1, 3, 1, 'worker',
           NOW() - make_interval(secs => $6::float),
           CASE WHEN $5 = 'completed' THEN NOW() END)`,
        [id, project, workflow, version, run.state, run.seconds]
      );
      for (const [counter, step] of run.steps.entries()) {
        await client.query(
          `INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind,
             state, attempt, started_at, saved_at, next_try_at, result, error)
           SELECT id, $2, project_id, $3, 1, '', $4, $5, $6, $7,
             started_at + make_interval(secs => $8::float), started_at + make_interval(secs => $9::float),
             started_at + make_interval(secs => $10::float), $11::json, $12::json
           FROM runs WHERE id = $1`,
          [
            id,
            newUuid(),
            counter,
            step.name,
            step.kind ?? "run",
            step.state ?? "completed",
            step.attempt ?? 1,
            step.from,
            step.to,
            step.nextTry ?? null,
            step.result === undefined ? null : JSON.stringify(step.result),
            step.error === undefined ? null : JSON.stringify(step.error),
          ]
        );
      }
      return { id: publicId("run", id), workflow: publicId("wf", workflow) };
    });
  }

  /**
   * Insert a worker that was sent one run. No process of it answers here, so a
   * test that needs one starts a real worker instead.
   */
  insertWorker(worker: { id: string; hostname: string; runId: string }) {
    return this.withDatabase(async (client) => {
      const project = this.getProjectId();
      await client.query(
        `INSERT INTO workers (id, project_id, queue_name, hostname, version, status)
         VALUES ($1, $2, 'default', $3, '1.4.0', 'active')`,
        [worker.id, project, worker.hostname]
      );
      await client.query(
        `INSERT INTO worker_tasks (worker_id, run_id, project_id, status, assigned_at, finished_at)
         VALUES ($1, $2, $3, 'completed', NOW() - INTERVAL '1240 milliseconds', NOW())`,
        [worker.id, databaseId(worker.runId), project]
      );
    });
  }

  /** Create a deployment of the environment label `production` that can be promoted. */
  async createDeployment(name: string) {
    const created = await this.request<{ id: string }>(
      "POST",
      "/v2/deployments",
      {
        environment: "production",
        artifact_uri: `https://artifacts.example.com/${name}.tar.gz`,
      }
    );
    await this.request("POST", `/v2/deployments/${created.id}/finalize`, {
      environment: "production",
    });
    return created;
  }

  /**
   * Insert an approval that waits. Only a run that reaches a step or an action
   * asks for one, so there is no route that creates it.
   */
  insertApproval(approval: {
    approvers: string[];
    requestedBy?: string;
    summary: string;
  }) {
    return this.withDatabase(async (client) => {
      const inserted = await client.query<{ id: string }>(
        `INSERT INTO approvals (
           project_id, run_id, action_id, approvers, requested_by, summary, expires_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, NOW() + INTERVAL '1 day')
         RETURNING id`,
        [
          this.getProjectId(),
          newUuid(),
          newUuid(),
          approval.approvers,
          approval.requestedBy ?? null,
          approval.summary,
        ]
      );
      return publicId("apr", inserted.rows[0].id);
    });
  }

  /** Answer an approval for somebody, the way the server stores an answer. */
  answerApproval(
    id: string,
    answer: {
      by: string;
      note?: string;
      reasonCode: string;
      verdict: "approve" | "reject";
    }
  ) {
    return this.withDatabase((client) =>
      client.query(
        `WITH answered AS (
           UPDATE approvals SET state = $2, reason_code = $3, decided_at = NOW()
           WHERE id = $1 AND project_id = $7
           RETURNING id, project_id
         )
         INSERT INTO approval_decisions (
           project_id, approval_id, decided_by, decided_by_type, decision, reason_code, note, channel
         )
         SELECT project_id, id, $4, 'user', $5, $3, $6, 'dashboard' FROM answered`,
        [
          id,
          answer.verdict === "approve" ? "approved" : "rejected",
          answer.reasonCode,
          answer.by,
          answer.verdict,
          answer.note ?? "",
          this.getProjectId(),
        ]
      )
    );
  }

  deleteApproval(id: string) {
    return this.withDatabase(async (client) => {
      await client.query(
        "DELETE FROM approval_decisions WHERE approval_id = $1",
        [id]
      );
      await client.query("DELETE FROM approvals WHERE id = $1", [id]);
    });
  }

  /** Poll project webhook deliveries until one matches an observable condition. */
  async waitForWebhookDelivery(
    predicate: (delivery: WebhookDelivery) => boolean,
    timeoutMs = 30_000
  ) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const deliveries = await this.listWebhookDeliveries({ limit: 100 });
      const match = deliveries.data.find(predicate);
      if (match) {
        return match;
      }
      await new Promise((r) => setTimeout(r, 1000));
    }
    throw new Error(
      `No webhook delivery matched predicate within ${timeoutMs}ms`
    );
  }

  // Events and waits
  listWaits(params?: { key?: string; limit?: number; status?: string }) {
    const query = new URLSearchParams();
    for (const [name, value] of Object.entries(params ?? {})) {
      query.set(name, String(value));
    }
    const qs = query.toString();
    return this.request<{ data: Wait[] }>(
      "GET",
      `/v2/waits${qs ? `?${qs}` : ""}`
    );
  }

  sendEvent(key: string, payload?: unknown) {
    return this.request<{ id: string }>("POST", "/v2/events", { key, payload });
  }

  /** Poll the waits of the project until one matches an observable condition. */
  async waitForWait(predicate: (wait: Wait) => boolean, timeoutMs = 30_000) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const waits = await this.listWaits({ limit: 100 });
      const match = waits.data.find(predicate);
      if (match) {
        return match;
      }
      await new Promise((r) => setTimeout(r, 1000));
    }
    throw new Error(`No wait matched predicate within ${timeoutMs}ms`);
  }

  // Pipelines
  listPipelines(params?: { search?: string }) {
    return this.listByName<{ id: string; name: string }>(
      "/v2/pipelines",
      params?.search
    );
  }

  createPipeline(data: {
    name: string;
    slug?: string;
    description?: string;
    steps?: unknown[];
    enabled?: boolean;
  }) {
    return this.request<{ id: string; name: string }>("POST", "/v2/pipelines", {
      project_id: this.getProjectId(),
      slug: data.slug ?? slugFromName(data.name),
      ...data,
    });
  }

  getPipeline(id: string) {
    return this.request<{ id: string; name: string; enabled: boolean }>(
      "GET",
      `/v2/pipelines/${id}`
    );
  }

  updatePipeline(id: string, data: { enabled?: boolean }) {
    return this.request<{ id: string; name: string; enabled: boolean }>(
      "PATCH",
      `/v2/pipelines/${id}`,
      data
    );
  }

  /** Deletes a pipeline. An event that was just sent ends its run a moment later, so a conflict is tried again. */
  async deletePipeline(id: string) {
    const deadline = Date.now() + 10_000;
    let response = await this.requestRaw("DELETE", `/v2/pipelines/${id}`);
    while (response.status === 409 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      response = await this.requestRaw("DELETE", `/v2/pipelines/${id}`);
    }
    if (!response.ok) {
      throw new Error(
        `API DELETE /v2/pipelines/${id} failed (${response.status}): ${response.text}`
      );
    }
  }

  triggerPipeline(id: string, payload?: unknown) {
    return this.request<PipelineRun>("POST", `/v2/pipelines/${id}/trigger`, {
      payload,
    });
  }

  listPipelineRuns(pipelineId: string, params?: { limit?: number }) {
    const query = new URLSearchParams({
      kind: "pipeline",
      target_id: pipelineId,
      limit: String(params?.limit ?? 20),
    });
    return this.request<{ data: PipelineRun[] }>("GET", `/v2/runs?${query}`);
  }

  getPipelineRun(id: string) {
    return this.request<PipelineRun>("GET", `/v2/runs/${id}`);
  }

  cancelPipelineRun(id: string) {
    return this.cancelRun(id);
  }

  listPipelineStepRuns(pipelineRunId: string) {
    return this.request<{ data: PipelineStepRun[] }>(
      "GET",
      `/v2/runs/${pipelineRunId}/steps`
    );
  }

  /** Poll until a pipeline run reaches one of the expected statuses. */
  async waitForPipelineRunStatus(
    pipelineRunId: string,
    targetStatuses: string[],
    timeoutMs = 30_000
  ) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const run = await this.getPipelineRun(pipelineRunId);
      if (targetStatuses.includes(run.status)) {
        return run;
      }
      await new Promise((r) => setTimeout(r, 1000));
    }
    throw new Error(
      `Pipeline run ${pipelineRunId} did not reach ${targetStatuses.join(
        "/"
      )} within ${timeoutMs}ms`
    );
  }

  // DLQ
  listDlqEntries(params?: { limit?: number }) {
    return this.request<{ data: Array<{ id: string }> }>(
      "GET",
      `/v2/dead-letters?limit=${params?.limit ?? 20}`
    );
  }

  replayDlqEntry(id: string) {
    return this.replayRun(id);
  }

  purgeDlqEntry(id: string) {
    return this.request("POST", `/v2/dead-letters/${id}/purge`);
  }

  /** Force a run into DLQ for deterministic dashboard coverage. */
  async forceRunDeadLetter(runId: string, error = "e2e forced dead letter") {
    await this.withDatabase(async (client) => {
      await client.query(
        `
          UPDATE runs
          SET state = 'dead_letter',
              error = $2,
              failure_reason = 'non_retryable',
              attempt = GREATEST(attempt, 1),
              finished_at = NOW()
          WHERE id = $1
        `,
        [runId, error]
      );
    });
  }

  // API Keys
  listApiKeys(params?: { limit?: number }) {
    const query = new URLSearchParams();
    if (params?.limit) {
      query.set("limit", String(params.limit));
    }
    const qs = query.toString();
    return this.request<{ data: ApiKey[] }>(
      "GET",
      `/v2/api-keys${qs ? `?${qs}` : ""}`
    );
  }

  createApiKey(data: {
    expires_in_days?: number;
    name: string;
    scopes?: string[];
  }) {
    return this.request<{ id: string; name: string; key: string }>(
      "POST",
      "/v2/api-keys",
      {
        project_id: this.getProjectId(),
        ...data,
      }
    );
  }

  revokeApiKey(id: string) {
    return this.request("DELETE", `/v2/api-keys/${id}`);
  }
}

/** Read the project and organization created by global setup, if available. */
function readProjectContext(): ProjectContext | null {
  return readRunContext();
}

function slugFromName(name: string) {
  const slug = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 80);
  return slug || `e2e-${Date.now()}`;
}
