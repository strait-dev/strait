import { createQueryKeyStore } from "@lukemorales/query-key-factory";
import type { ListParams, RunFilter } from "@/hooks/api/types";

type ListJobsSearch = ListParams & { status?: string; search?: string };
type ListRunsSearch = ListParams & RunFilter;
type ListSchedulesSearch = ListParams & {
  target_id?: string;
  kind?: string;
};
type ListPipelinesSearch = ListParams & { search?: string };
type ListWorkflowsSearch = ListParams & { archived?: boolean };
type ListWebhooksSearch = ListParams;
type ListWaitsSearch = ListParams & { status?: string; run_id?: string };
type ListApprovalsSearch = ListParams & { status?: string; waiting?: boolean };
type AuditSearch = ListParams & {
  days: number;
  person?: string;
  resource?: string;
};
type ListDlqSearch = ListParams & { search?: string };

/**
 * Centralized query key store for the entire application.
 * All query and mutation keys should be defined here as a single source of truth.
 *
 * Usage:
 * ```ts
 * import { queryKeys } from "@/hooks/query-keys";
 *
 * // In queryOptions:
 * queryKey: queryKeys.jobs.list(search).queryKey
 *
 * // For invalidation:
 * queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def })
 * ```
 */
export const queryKeys = createQueryKeyStore({
  auth: {
    accounts: null,
    passkeys: null,
    sessions: null,
  },

  users: {
    update: null,
  },

  organizations: {
    list: null,
    detail: (organizationId: string) => [organizationId],
  },

  invitations: {
    list: (organizationId: string) => [organizationId],
    detail: (invitationId: string) => [invitationId],
  },

  members: {
    list: (organizationId: string) => [organizationId],
  },

  userInvitations: {
    list: null,
  },

  usage: {
    limits: null,
    projectCosts: null,
    projectBudget: (projectId: string) => [projectId],
    anomalyAlerts: null,
    anomalyConfig: null,
  },

  projects: {
    list: (organizationId: string) => [organizationId],
    detail: (id: string) => [id],
  },

  projectPermissions: {
    detail: (projectId: string) => [projectId],
  },

  onboarding: {
    complete: null,
  },

  jobs: {
    list: (search?: ListJobsSearch) => [{ search }],
    detail: (id: string) => [id],
  },

  runs: {
    list: (search?: ListRunsSearch) => [{ search }],
    detail: (id: string) => [id],
    events: (runId: string) => [runId],
    steps: (runId: string) => [runId],
  },

  schedules: {
    list: (search?: ListSchedulesSearch) => [{ search }],
    detail: (id: string) => [id],
  },

  pipelines: {
    list: (search?: ListPipelinesSearch) => [{ search }],
    detail: (id: string) => [id],
    steps: (pipelineId: string) => [pipelineId],
  },

  workflows: {
    list: (search?: ListWorkflowsSearch) => [{ search }],
    detail: (id: string) => [id],
    versions: (workflowId: string) => [workflowId],
  },

  deployments: {
    list: (search?: ListParams) => [{ search }],
  },

  webhooks: {
    list: (search?: ListWebhooksSearch) => [{ search }],
    detail: (id: string) => [id],
    deliveries: (webhookId: string) => [webhookId],
    projectSecret: null,
  },

  events: {
    list: (search?: ListParams) => [{ search }],
    detail: (id: string) => [id],
    storage: null,
  },

  eventSources: {
    list: null,
  },

  eventTriggers: {
    list: null,
  },

  waits: {
    list: (search?: ListWaitsSearch) => [{ search }],
  },

  logDrains: {
    list: null,
  },

  workers: {
    list: (search?: ListParams) => [{ search }],
    detail: (id: string) => [id],
    tasks: (workerId: string, search?: ListParams) => [workerId, { search }],
    signingSecret: (environment: string) => [environment],
  },

  environments: {
    list: null,
    detail: (id: string) => [id],
  },

  secrets: {
    list: (environmentId: string) => [environmentId],
  },

  notificationChannels: {
    list: null,
    deliveries: (search?: ListParams) => [{ search }],
  },

  auditLog: {
    list: (search: AuditSearch) => [{ search }],
  },

  approvals: {
    list: (search?: ListApprovalsSearch) => [{ search }],
    detail: (id: string) => [id],
    roles: null,
  },

  dlq: {
    list: (search?: ListDlqSearch) => [{ search }],
  },

  apiKeys: {
    list: (search?: ListParams) => [{ search }],
  },

  oauthConsents: {
    list: null,
  },
});
