/**
 * Shared types for the project cost, budget, and anomaly hooks.
 *
 * These mirror the Go API responses for `/v1/usage/projects`,
 * `/v1/project-budget`, `/v1/usage/anomalies`, and `/v1/anomaly-config`.
 */

/** Budget action determining behavior when a project budget is reached. */
export type LimitAction = "reject" | "notify";

/** Anomaly severity levels returned by the anomaly detection endpoint. */
export type AnomalySeverity = "warning" | "high" | "critical";

/** Refetch every 10 minutes (600,000 ms). */
export const REFETCH_10M = 600_000;
