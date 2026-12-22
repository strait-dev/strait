import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer, ApiRequestBody } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type Environment = ApiAnswer<"GET", "/v2/environments">["data"][number];
export type NewEnvironment = Pick<
  ApiRequestBody<"POST", "/v2/environments">,
  "name" | "slug" | "parent_id"
>;

/** The most that one page of the API holds. */
const LONGEST_LIST = 100;

const fetchEnvironments = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<PaginatedResponse<Environment>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/environments", { query: { limit: LONGEST_LIST } })
    );
  });

const fetchEnvironment = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Environment> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/environments/{environment_id}", {
        path: { environment_id: data.id },
      })
    );
  });

const createEnvironmentFn = createServerFn({ method: "POST" })
  .validator((data: NewEnvironment) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Environment> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("POST", "/v2/environments", { body: data })
    );
  });

const setEnvironmentArchivedFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; archived: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "POST",
        data.archived
          ? "/v2/environments/{environment_id}/archive"
          : "/v2/environments/{environment_id}/unarchive",
        { path: { environment_id: data.id } }
      )
    );
  });

const deleteEnvironmentFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/environments/{environment_id}", {
        path: { environment_id: data.id },
      })
    );
  });

export const environmentsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.environments.list.queryKey,
    queryFn: () => fetchEnvironments(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const environmentQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.environments.detail(id).queryKey,
    queryFn: () => fetchEnvironment({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useCreateEnvironment = () =>
  useResourceMutation({
    event: "environment_created",
    mutate: (data: NewEnvironment) => createEnvironmentFn({ data }),
    keys: [queryKeys.environments._def],
    done: "Environment created.",
    failed: "The environment was not created.",
  });

export const useSetEnvironmentArchived = () =>
  useResourceMutation({
    event: "environment_archived",
    mutate: (data: { id: string; archived: boolean }) =>
      setEnvironmentArchivedFn({ data }),
    // Archiving pauses the jobs of the environment.
    keys: [queryKeys.environments._def, queryKeys.jobs._def],
    failed: "The environment did not change.",
  });

export const useDeleteEnvironment = () =>
  useResourceMutation({
    event: "environment_deleted",
    mutate: (data: { id: string }) => deleteEnvironmentFn({ data }),
    keys: [queryKeys.environments.list.queryKey],
    done: "Environment deleted.",
    failed: "The environment was not deleted.",
  });
