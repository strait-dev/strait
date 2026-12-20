import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { PaginatedResponse } from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type Workflow = ApiAnswer<"GET", "/v2/workflows">["data"][number];

const WORKFLOWS_LIMIT = 100;

const fetchWorkflows = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<PaginatedResponse<Workflow>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/workflows", { query: { limit: WORKFLOWS_LIMIT } })
    );
  });

export const workflowsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.workflows.list.queryKey,
    queryFn: () => fetchWorkflows(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });
