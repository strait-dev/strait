import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type Workflow = ApiAnswer<"GET", "/v2/workflows">["data"][number];
export type WorkflowVersion = ApiAnswer<
  "GET",
  "/v2/workflows/{workflow_id}/versions"
>["data"][number];

export type WorkflowSearch = ListParams & { archived?: boolean };

const WORKFLOWS_LIMIT = 100;

const fetchWorkflows = createServerFn({ method: "GET" })
  .validator((data: WorkflowSearch) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PaginatedResponse<Workflow>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/workflows", {
        query: {
          limit: data.limit,
          cursor: data.cursor,
          archived:
            data.archived === undefined
              ? undefined
              : (`${data.archived}` as const),
        },
      })
    );
  });

const fetchWorkflow = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Workflow> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/workflows/{workflow_id}", {
        path: { workflow_id: data.id },
      })
    );
  });

const fetchWorkflowVersions = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(
    async ({ context, data }): Promise<PaginatedResponse<WorkflowVersion>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/workflows/{workflow_id}/versions", {
          path: { workflow_id: data.id },
        })
      );
    }
  );

const triggerWorkflowFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; input: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<{ id: string }> => {
    await requireActiveProjectAccess(context);
    const run = await runWithSentryReport(
      apiEffect("POST", "/v2/workflows/{workflow_id}/trigger", {
        path: { workflow_id: data.id },
        body: { payload: JSON.parse(data.input) },
      })
    );
    return { id: run.id };
  });

const setWorkflowEnabledFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; enabled: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("PATCH", "/v2/workflows/{workflow_id}", {
        path: { workflow_id: data.id },
        body: { enabled: data.enabled },
      })
    );
  });

const setWorkflowArchivedFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; archived: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "POST",
        data.archived
          ? "/v2/workflows/{workflow_id}/archive"
          : "/v2/workflows/{workflow_id}/unarchive",
        { path: { workflow_id: data.id } }
      )
    );
  });

export const workflowsQueryOptions = (
  search: WorkflowSearch = { limit: WORKFLOWS_LIMIT }
) =>
  queryOptions({
    queryKey: queryKeys.workflows.list(search).queryKey,
    queryFn: () => fetchWorkflows({ data: search }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const workflowQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.workflows.detail(id).queryKey,
    queryFn: () => fetchWorkflow({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const workflowVersionsQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.workflows.versions(id).queryKey,
    queryFn: () => fetchWorkflowVersions({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useTriggerWorkflow = () =>
  useResourceMutation({
    event: "workflow_triggered",
    mutate: (data: { id: string; input: string }) =>
      triggerWorkflowFn({ data }),
    keys: [queryKeys.runs._def],
    failed: "The workflow did not start.",
  });

export const useSetWorkflowEnabled = () =>
  useResourceMutation({
    event: "workflow_enabled_changed",
    mutate: (data: { id: string; enabled: boolean }) =>
      setWorkflowEnabledFn({ data }),
    keys: [queryKeys.workflows._def],
    failed: "The workflow did not change.",
  });

export const useSetWorkflowArchived = () =>
  useResourceMutation({
    event: "workflow_archived_changed",
    mutate: (data: { id: string; archived: boolean }) =>
      setWorkflowArchivedFn({ data }),
    keys: [queryKeys.workflows._def],
    failed: "The workflow did not change.",
  });
