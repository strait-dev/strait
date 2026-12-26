import { toast } from "@setluca/ui/components/toast";
import {
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { LogDrain, PaginatedResponse } from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiRequestBody } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const fetchLogDrains = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<PaginatedResponse<LogDrain>> => {
    await requireActiveProjectAccess(context);
    const page = await runWithSentryReport(apiEffect("GET", "/v2/log-drains"));
    // How a drain signs in is not for the page, whatever the API sends of it.
    return {
      ...page,
      data: page.data.map(({ auth_config: _hidden, ...drain }) => drain),
    };
  });

export type CreateLogDrainInput = Omit<
  ApiRequestBody<"POST", "/v2/log-drains">,
  "project_id" | "$schema"
>;

const createLogDrainFn = createServerFn({ method: "POST" })
  .validator((data: CreateLogDrainInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    const projectId = await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/log-drains", {
        body: { ...data, project_id: projectId },
      })
    );
  });

const setLogDrainEnabledFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; enabled: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("PATCH", "/v2/log-drains/{log_drain_id}", {
        path: { log_drain_id: data.id },
        body: { enabled: data.enabled },
      })
    );
  });

const deleteLogDrainFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/log-drains/{log_drain_id}", {
        path: { log_drain_id: data.id },
      })
    );
  });

export const logDrainsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.logDrains.list.queryKey,
    queryFn: () => fetchLogDrains(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useCreateLogDrain = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["logDrains", "create"],
    // The input holds a token, so it must not stay in the mutation cache.
    gcTime: 0,
    mutationFn: (data: CreateLogDrainInput) => createLogDrainFn({ data }),
    onSuccess: () => {
      toast.success("Log drain created.");
      getPostHog()?.capture("log_drain_created");
    },
    onError: (err) => {
      toast.error("Failed to create log drain.");
      getPostHog()?.capture("mutation_error", {
        action: "log_drain_created",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.logDrains._def });
    },
  });
};

export const useSetLogDrainEnabled = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["logDrains", "enable"],
    mutationFn: (data: { id: string; enabled: boolean }) =>
      setLogDrainEnabledFn({ data }),
    onSuccess: () => {
      getPostHog()?.capture("log_drain_changed");
    },
    onError: (err) => {
      toast.error("Failed to change log drain.");
      getPostHog()?.capture("mutation_error", {
        action: "log_drain_changed",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.logDrains._def });
    },
  });
};

export const useDeleteLogDrain = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["logDrains", "delete"],
    mutationFn: (data: { id: string }) => deleteLogDrainFn({ data }),
    onSuccess: () => {
      toast.success("Log drain deleted.");
      getPostHog()?.capture("log_drain_deleted");
    },
    onError: (err) => {
      toast.error("Failed to delete log drain.");
      getPostHog()?.capture("mutation_error", {
        action: "log_drain_deleted",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.logDrains._def });
    },
  });
};
