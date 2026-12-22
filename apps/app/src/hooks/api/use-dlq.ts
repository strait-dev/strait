import { toast } from "@setluca/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  ListParams,
  PaginatedResponse,
  RunSummary,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const fetchDlqRuns = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<RunSummary>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/dead-letters", {
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
    }
  );

const purgeDlqRunFn = createServerFn({ method: "POST" })
  .validator((data: { runId: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/dead-letters/{run_id}/purge", {
        path: { run_id: data.runId },
      })
    );
  });

const bulkReplayDlqFn = createServerFn({ method: "POST" })
  .validator((data: { run_ids: string[] }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    await requireActiveProjectAccess(context);
    const { replayed, skipped, failed } = await runWithSentryReport(
      apiEffect("POST", "/v2/runs/bulk-replay", {
        body: { run_ids: data.run_ids, from: "start" },
      })
    );
    return { replayed, skipped, failed };
  });

export const dlqQueryOptions = (search?: ListParams) =>
  queryOptions({
    queryKey: queryKeys.dlq.list(search).queryKey,
    queryFn: () => fetchDlqRuns({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

const removeIdsFromDlqLists = (
  queryClient: ReturnType<typeof useQueryClient>,
  ids: string[]
) => {
  const idSet = new Set(ids);
  queryClient.setQueriesData<PaginatedResponse<RunSummary>>(
    { queryKey: queryKeys.dlq.list._def },
    (old) =>
      old ? { ...old, data: old.data.filter((r) => !idSet.has(r.id)) } : old
  );
};

const snapshotDlqLists = (queryClient: ReturnType<typeof useQueryClient>) =>
  queryClient.getQueriesData<PaginatedResponse<RunSummary>>({
    queryKey: queryKeys.dlq.list._def,
  });

const restoreDlqLists = (
  queryClient: ReturnType<typeof useQueryClient>,
  snapshot: ReturnType<typeof snapshotDlqLists>
) => {
  for (const [key, data] of snapshot) {
    queryClient.setQueryData(key, data);
  }
};

export const usePurgeDlqItem = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["dlq", "purge"],
    mutationFn: (data: { id: string }) =>
      purgeDlqRunFn({ data: { runId: data.id } }),
    onMutate: async (variables) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.dlq.list._def });
      const previousLists = snapshotDlqLists(queryClient);
      removeIdsFromDlqLists(queryClient, [variables.id]);
      return { previousLists };
    },
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("dlq_item_purged", { run_id: variables.id });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to purge dead letter.");
      if (context?.previousLists) {
        restoreDlqLists(queryClient, context.previousLists);
      }
      getPostHog()?.capture("mutation_error", {
        action: "dlq_item_purged",
        error_message: err instanceof Error ? err.message : "Unknown error",
        run_id: variables.id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.dlq._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};

export const useBulkReplayDlq = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["dlq", "bulkReplay"],
    mutationFn: (data: { ids: string[] }) =>
      bulkReplayDlqFn({ data: { run_ids: data.ids } }),
    onMutate: async (variables) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.dlq.list._def });
      const previousLists = snapshotDlqLists(queryClient);
      removeIdsFromDlqLists(queryClient, variables.ids);
      return { previousLists };
    },
    onSuccess: ({ replayed, skipped, failed }) => {
      if (skipped + failed > 0) {
        toast.error(
          `Replayed ${replayed} dead letters. ${failed} failed and ${skipped} were skipped.`
        );
      }
      getPostHog()?.capture("dlq_bulk_replayed", { count: replayed });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to replay dead letters.");
      if (context?.previousLists) {
        restoreDlqLists(queryClient, context.previousLists);
      }
      getPostHog()?.capture("mutation_error", {
        action: "dlq_bulk_replayed",
        error_message: err instanceof Error ? err.message : "Unknown error",
        count: variables.ids.length,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.dlq._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};

export const useBulkPurgeDlq = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["dlq", "bulkPurge"],
    mutationFn: async (data: { ids: string[] }) => {
      await Promise.all(
        data.ids.map((id) => purgeDlqRunFn({ data: { runId: id } }))
      );
    },
    onMutate: async (variables) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.dlq.list._def });
      const previousLists = snapshotDlqLists(queryClient);
      removeIdsFromDlqLists(queryClient, variables.ids);
      return { previousLists };
    },
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("dlq_bulk_purged", {
        count: variables.ids.length,
      });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to purge dead letters.");
      if (context?.previousLists) {
        restoreDlqLists(queryClient, context.previousLists);
      }
      getPostHog()?.capture("mutation_error", {
        action: "dlq_bulk_purged",
        error_message: err instanceof Error ? err.message : "Unknown error",
        count: variables.ids.length,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.dlq._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};
