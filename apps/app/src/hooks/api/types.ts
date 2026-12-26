// Canonical frontend types for the orchestration data model.
// Run `bun run generate:api` to regenerate the schema from the Go API.

import type { ApiAnswer, ApiRequestBody } from "@/lib/api/operations";
import type { components } from "@/lib/api/schema";

type Schema = components["schemas"];

/**
 * Every API shape below is read from the generated schema, so a field or an
 * enum value the server changes breaks `bun run typecheck` here instead of
 * showing up as a wrong screen. Only types the API does not describe stay
 * hand-written, and they say so.
 */

/** A run of any kind. What only one kind has is in the block of that kind. */
export type Run = ApiAnswer<"GET", "/v2/runs/{run_id}">;

/**
 * A run in a list. Payload, result and dispatch trace only come from
 * GET /v2/runs/{run_id}.
 */
export type RunSummary = ApiAnswer<"GET", "/v2/runs">["data"][number];

/** What a run executes. */
export type RunKind = Run["kind"];

/** The eleven statuses of a run. */
export type RunStatus = Run["status"];

/** Why a run ended failed or dead_letter. */
export type FailureReason = NonNullable<Run["failure_reason"]>;

/** Which runs a list has. */
export type RunFilter = {
  kind?: RunKind;
  target_id?: string;
  parent_run_id?: string;
  schedule_id?: string;
  /** Leaves out the runs that another run started. */
  top_level?: boolean;
  statuses?: RunStatus[];
};

/** A step of a pipeline run or of a workflow run. */
export type RunStep = ApiAnswer<
  "GET",
  "/v2/runs/{run_id}/steps"
>["data"][number];

/** Where a replay starts: everything again, or a pipeline from a step. */
export type ReplayFrom = ApiRequestBody<"POST", "/v2/runs/{run_id}/replay">;

/** The kinds of pipeline step. */
export type PipelineStepType = NonNullable<Schema["PipelineStep"]["step_type"]>;

/**
 * Status of a step node in the pipeline graph. The graph is drawn from the
 * pipeline definition, which carries no step runs, so the dashboard owns it.
 */
export type StepRunStatus =
  | "pending"
  | "waiting"
  | "running"
  | "completed"
  | "failed"
  | "skipped"
  | "canceled";

/** Timing breakdown for a job run execution. */
export type ExecutionTrace = Schema["ExecutionTrace"];

/** An approval as the signed-in person sees it. */
export type Approval = Schema["ApprovalResponse"];

/** Where an approval is. */
export type ApprovalStatus = Approval["status"];

/** The answer a person gives to an approval. */
export type ApprovalAnswer = Pick<
  Schema["DecideApprovalRequest"],
  "reason_code" | "note"
> & { verdict: "approve" | "reject" };

/** Job definition. */
export type Job = Schema["Job"];

/** Pipeline step (node in a pipeline DAG). */
export type PipelineStep = Schema["PipelineStep"];

/** Webhook subscription. */
export type WebhookSubscription = ApiAnswer<
  "GET",
  "/v2/webhook-subscriptions"
>["data"][number];

/** One webhook subscription. Its URL is the scheme and the host only. */
export type WebhookDetail = ApiAnswer<
  "GET",
  "/v2/webhook-subscriptions/{webhook_subscription_id}"
>;

/** Webhook delivery. */
export type WebhookDelivery = Schema["WebhookDelivery"];

/** Run event. */
export type RunEvent = Schema["RunEvent"];

/** A run that waits for an event. */
export type Wait = ApiAnswer<"GET", "/v2/waits">["data"][number];

/** An event that came in. */
export type StoredEvent = ApiAnswer<"GET", "/v2/events">["data"][number];

/** A rule that starts a run for each event of a source. */
export type EventTrigger = ApiAnswer<
  "GET",
  "/v2/event-triggers"
>["data"][number];

/** Where events come from. */
export type EventSource = Schema["EventSource"];

/** Where the logs of the project are sent. */
export type LogDrain = Schema["LogDrain"];
export type Schedule = ApiAnswer<"GET", "/v2/schedules/{schedule_id}">;

/** API key, without the key itself: only the answer of its creation has that. */
export type APIKey = Schema["APIKey"];

/** Pipeline definition. Its steps come from the steps endpoint. */
export type Pipeline = Omit<Schema["PipelineResponse"], "steps">;

/**
 * What a trigger of a job did. It has no run id when the job collects triggers
 * first, as a debounced or a batched one does.
 */
export type TriggeredJob = ApiAnswer<"POST", "/v2/jobs/{job_id}/trigger">;

/** One page of a list, as the typed client gives it. */
export type PaginatedResponse<T> = Omit<
  Schema["PageJob"],
  "$schema" | "data"
> & {
  data: T[];
};

/** Common search/filter params for list endpoints (cursor-based). */
export type ListParams = {
  limit?: number;
  cursor?: string;
};

/** Job health stats from GET /v2/jobs/{job_id}/health. */
export type JobHealthResponse = Schema["JobHealthResponse"];

/** Frontend-managed project entity (stored in the auth DB). */
export type Project = {
  id: string;
  organization_id: string;
  name: string;
  slug: string;
  description: string;
  created_by: string;
  created_at: string;
  updated_at: string;
};

/** The graph of a pipeline run, with the steps of the version it ran. */
export type RunGraph = ApiAnswer<"GET", "/v2/runs/{run_id}/graph">;
