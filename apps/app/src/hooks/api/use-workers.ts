import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { HIGH_CHURN_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type Worker = ApiAnswer<"GET", "/v2/workers">["data"][number];
export type WorkerTask = ApiAnswer<
  "GET",
  "/v2/workers/{worker_id}/tasks"
>["data"][number];

const fetchWorkers = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PaginatedResponse<Worker>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/workers", {
        query: { limit: data.limit, cursor: data.cursor },
      })
    );
  });

const fetchWorker = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Worker> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/workers/{worker_id}", {
        path: { worker_id: data.id },
      })
    );
  });

const fetchWorkerTasks = createServerFn({ method: "GET" })
  .validator((data: ListParams & { workerId: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<WorkerTask>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/workers/{worker_id}/tasks", {
          path: { worker_id: data.workerId },
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
    }
  );

const disconnectWorkerFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/workers/{worker_id}/disconnect", {
        path: { worker_id: data.id },
      })
    );
  });

export const workersQueryOptions = (search: ListParams) =>
  queryOptions({
    queryKey: queryKeys.workers.list(search).queryKey,
    queryFn: () => fetchWorkers({ data: search }),
    staleTime: HIGH_CHURN_STALE_TIME,
    placeholderData: keepPreviousData,
  });

export const workerQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.workers.detail(id).queryKey,
    queryFn: () => fetchWorker({ data: { id } }),
    staleTime: HIGH_CHURN_STALE_TIME,
  });

export const workerTasksQueryOptions = (workerId: string, search: ListParams) =>
  queryOptions({
    queryKey: queryKeys.workers.tasks(workerId, search).queryKey,
    queryFn: () => fetchWorkerTasks({ data: { workerId, ...search } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    placeholderData: keepPreviousData,
  });

export const useDisconnectWorker = () =>
  useResourceMutation({
    event: "worker_disconnected",
    mutate: (data: { id: string }) => disconnectWorkerFn({ data }),
    keys: [queryKeys.workers._def],
    done: "The worker is disconnected.",
    failed: "The worker did not answer.",
  });
