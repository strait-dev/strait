// Canonical frontend types for the orchestration data model.
// Run `bun run generate:api` to regenerate the schema from the Go API.

import type { components } from "@/lib/api/schema";

type Schema = components["schemas"];

/**
 * Every API shape below is read from the generated schema, so a field or an
 * enum value the server changes breaks `bun run typecheck` here instead of
 * showing up as a wrong screen. Only types the API does not describe stay
 * hand-written, and they say so.
 */

/** The eleven states of a run. */
export type RunStatus = Schema["JobRun"]["status"];

/** Why a run ended failed or dead_letter. */
export type FailureReason = NonNullable<Schema["JobRun"]["failure_reason"]>;

/** The states of a workflow run. */
export type WorkflowRunStatus = Schema["WorkflowRun"]["status"];

/** The kinds of workflow step. */
export type WorkflowStepType = NonNullable<Schema["WorkflowStep"]["step_type"]>;

/** How a workflow picks the version a run uses. */
export type VersionPolicy = NonNullable<
  Schema["WorkflowResponse"]["version_policy"]
>;

/**
 * Status of a step node in the workflow graph. The graph is drawn from the
 * workflow definition, which carries no step runs, so the dashboard owns it.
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

/** Job definition. */
export type Job = Schema["Job"];

/** Job run. */
export type JobRun = Schema["JobRun"];

/**
 * A run as the list endpoints return it. Payload, result and execution trace
 * only come from GET /v1/runs/:id.
 */
export type RunSummary = Schema["RunListResponse"]["data"][number];

/** Workflow step (node in a workflow DAG). */
export type WorkflowStep = Schema["WorkflowStep"];

/** Workflow run. */
export type WorkflowRun = Schema["WorkflowRun"];

/** Webhook subscription. */
export type WebhookSubscription = Schema["WebhookSubscription"];

/** Webhook delivery. */
export type WebhookDelivery = Schema["WebhookDelivery"];

/** Run event. */
export type RunEvent = Schema["RunEvent"];

/** Event trigger (durable wait). */
export type EventTrigger = Schema["EventTrigger"];

/** API key (create response includes the key field). */
export type APIKey = Schema["CreateAPIKeyResponse"];

/** Workflow definition. Its steps come from the steps endpoint. */
export type Workflow = Omit<Schema["WorkflowResponse"], "steps">;

/** Union of RunStatus and WorkflowRunStatus, used by StatusBadge. */
export type DisplayStatus = RunStatus | WorkflowRunStatus;

/** Cursor-based paginated response matching the Go API envelope. */
export type PaginatedResponse<T> = Omit<
  Schema["PaginatedResponse"],
  "$schema" | "data"
> & {
  data: T[];
};

/** Common search/filter params for list endpoints (cursor-based). */
export type ListParams = {
  limit?: number;
  cursor?: string;
};

/** Job health stats from GET /v1/jobs/:id/health. */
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

/** Queue stats from GET /v1/stats. */
export type QueueStatsResponse = Schema["QueueStats"];

/** Individual job performance metrics from analytics. */
export type JobPerformance = Schema["JobPerformance"];

/** Run throughput broken down by status. */
export type ThroughputStats = Schema["ThroughputStats"];

/** Overall health summary from analytics. */
export type HealthSummary = Schema["HealthSummary"];

/** Performance analytics from GET /v1/analytics/performance. */
export type PerformanceAnalytics = Schema["PerformanceAnalytics"];
