import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import {
  DEFAULT_GC_TIME,
  DEFAULT_STALE_TIME,
  HIGH_CHURN_STALE_TIME,
} from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiErrorStatus } from "@/lib/api-error-status";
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

/** When the secret that signs workflow calls was made. Null before the first. */
export type WorkerSigningSecretDates = ApiAnswer<
  "GET",
  "/v2/settings/worker-signing-secret"
>;

/** The new secret in the clear: no other answer has it. */
export type RotatedWorkerSigningSecret = ApiAnswer<
  "POST",
  "/v2/settings/worker-signing-secret/rotate"
>;

/** The environment of the workers' API key, or "" for a key without one. */
type SecretScope = { environment: string };

const scopeQuery = ({ environment }: SecretScope) => ({
  environment: environment || undefined,
});

const fetchWorkerSigningSecret = createServerFn({ method: "GET" })
  .validator((data: SecretScope) => data)
  .middleware([authMiddleware])
  .handler(
    async ({ context, data }): Promise<WorkerSigningSecretDates | null> => {
      await requireActiveProjectAccess(context);
      try {
        return await runWithSentryReport(
          apiEffect("GET", "/v2/settings/worker-signing-secret", {
            query: scopeQuery(data),
          }),
          (error) => apiErrorStatus(error) === 404
        );
      } catch (error) {
        if (apiErrorStatus(error) === 404) {
          return null;
        }
        throw error;
      }
    }
  );

const rotateWorkerSigningSecretFn = createServerFn({ method: "POST" })
  .validator((data: SecretScope & { grace_period_secs: number }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<RotatedWorkerSigningSecret> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("POST", "/v2/settings/worker-signing-secret/rotate", {
        query: scopeQuery(data),
        body: { grace_period_secs: data.grace_period_secs },
      })
    );
  });

const deleteWorkerSigningSecretFn = createServerFn({ method: "POST" })
  .validator((data: SecretScope) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/settings/worker-signing-secret", {
        query: scopeQuery(data),
      })
    );
  });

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

export const workerSigningSecretQueryOptions = (environment: string) =>
  queryOptions({
    queryKey: queryKeys.workers.signingSecret(environment).queryKey,
    queryFn: () => fetchWorkerSigningSecret({ data: { environment } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useRotateWorkerSigningSecret = (environment: string) =>
  useResourceMutation({
    event: "worker_signing_secret_rotated",
    mutate: (data: { grace_period_secs: number }) =>
      rotateWorkerSigningSecretFn({ data: { environment, ...data } }),
    keys: [queryKeys.workers.signingSecret(environment).queryKey],
    failed: "The signing secret was not changed.",
    secret: true,
  });

export const useDeleteWorkerSigningSecret = (environment: string) =>
  useResourceMutation({
    event: "worker_signing_secret_deleted",
    mutate: () => deleteWorkerSigningSecretFn({ data: { environment } }),
    keys: [queryKeys.workers.signingSecret(environment).queryKey],
    done: "The signing secret is deleted.",
    failed: "The signing secret was not deleted.",
  });
