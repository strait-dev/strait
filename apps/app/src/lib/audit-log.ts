import type { AuditEvent } from "@/hooks/api/use-audit-log";

/** How far back the page reads, in days. The API reads 90 days at most. */
export const AUDIT_PERIODS = [1, 7, 30, 90] as const;
export const DEFAULT_AUDIT_PERIOD = 30;

const DAY_MS = 86_400_000;

/** Both ends are given, so that the two never lie more than 90 days apart. */
export function auditPeriod(days: number, now: Date) {
  return {
    from: new Date(now.getTime() - days * DAY_MS).toISOString(),
    to: now.toISOString(),
  };
}

/** The kinds of things that a person looks for, in the words of the pages. */
export const AUDIT_RESOURCES = {
  api_key: "API keys",
  approval: "Approvals",
  deployment_version: "Deployments",
  environment: "Environments",
  event_source: "Event sources",
  job: "Jobs",
  log_drain: "Log drains",
  notification_channel: "Notification channels",
  pipeline: "Pipelines",
  project_settings: "Project settings",
  role: "Roles",
  run: "Runs",
  secret: "Secrets",
  webhook_subscription: "Webhooks",
  worker: "Workers",
} as const;

/** Starts the name of a part of Strait that did something by itself. */
const SYSTEM_ACTOR = "system:";

/** Who did it: a person by name, a key by its id, or Strait itself. */
export function auditActor(
  event: Pick<AuditEvent, "actor_id">,
  people: Map<string, string>
): string {
  const { actor_id: id } = event;
  return !id || id.startsWith(SYSTEM_ACTOR) ? "Strait" : (people.get(id) ?? id);
}
