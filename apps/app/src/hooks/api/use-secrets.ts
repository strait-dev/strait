import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

/** What the API tells of a secret. It never gives the value. */
export type Secret = ApiAnswer<"GET", "/v2/secrets">["data"][number];

/** The most that one page of the API holds. */
const LONGEST_LIST = 100;

const fetchSecrets = createServerFn({ method: "GET" })
  .validator((data: { environmentId: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PaginatedResponse<Secret>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/secrets", {
        query: { environment: data.environmentId, limit: LONGEST_LIST },
      })
    );
  });

export type NewSecret = {
  environmentId: string;
  /** The job that gets the secret. Without one it is a variable of the environment. */
  jobId?: string;
  key: string;
  value: string;
};

const createSecretFn = createServerFn({ method: "POST" })
  .validator((data: NewSecret) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/secrets", {
        body: {
          environment: data.environmentId,
          job_id: data.jobId,
          secret_key: data.key,
          value: data.value,
        },
      })
    );
  });

const replaceSecretFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; value: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("PATCH", "/v2/secrets/{secret_id}", {
        path: { secret_id: data.id },
        body: { value: data.value },
      })
    );
  });

const deleteSecretFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/secrets/{secret_id}", {
        path: { secret_id: data.id },
      })
    );
  });

export const secretsQueryOptions = (environmentId: string) =>
  queryOptions({
    queryKey: queryKeys.secrets.list(environmentId).queryKey,
    queryFn: () => fetchSecrets({ data: { environmentId } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

const keys = [queryKeys.secrets._def, queryKeys.environments._def];

export const useCreateSecret = () =>
  useResourceMutation({
    event: "secret_created",
    mutate: (data: NewSecret) => createSecretFn({ data }),
    keys,
    done: "Saved. The value is not shown again.",
    failed: "The secret was not saved.",
    secret: true,
  });

export const useReplaceSecret = () =>
  useResourceMutation({
    event: "secret_replaced",
    mutate: (data: { id: string; value: string }) => replaceSecretFn({ data }),
    keys,
    done: "The new value is saved.",
    failed: "The value was not replaced.",
    secret: true,
  });

export const useDeleteSecret = () =>
  useResourceMutation({
    event: "secret_deleted",
    mutate: (data: { id: string }) => deleteSecretFn({ data }),
    keys,
    done: "Secret deleted.",
    failed: "The secret was not deleted.",
  });
