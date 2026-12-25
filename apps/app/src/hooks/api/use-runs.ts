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
  ReplayFrom,
  Run,
  RunEvent,
  RunFilter,
  RunGraph,
  RunStep,
  RunSummary,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, HIGH_CHURN_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiPath } from "@/lib/api/operations";
import {
  apiDownloadEffect,
  apiEffect,
  runWithSentryReport,
} from "@/lib/effect-api.server";
import { passDownload, saveFile } from "@/lib/save-file";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const RUN_DETAIL_RETRY_COUNT = 2;
const RUN_DETAIL_RETRY_BASE_MS = 1000;
const RUN_DETAIL_RETRY_MAX_MS = 3000;

const runDetailRetryDelay = (attempt: number) =>
  Math.min(RUN_DETAIL_RETRY_BASE_MS * attempt, RUN_DETAIL_RETRY_MAX_MS);

type RunsSearch = ListParams & RunFilter;

const fetchRuns = createServerFn({ method: "GET" })
  .validator((data: RunsSearch) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<RunSummary>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/runs", {
          query: {
            limit: data.limit,
            cursor: data.cursor,
            kind: data.kind,
            target_id: data.target_id,
            parent_run_id: data.parent_run_id,
            schedule_id: data.schedule_id,
            top_level: data.top_level,
            statuses: data.statuses,
          },
        })
      );
    }
  );

const fetchRun = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Run> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/runs/{run_id}", { path: { run_id: data.id } })
      );
    }
  );

const fetchRunEvents = createServerFn({ method: "GET" })
  .validator((data: { runId: string; limit?: number; cursor?: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<RunEvent>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/runs/{run_id}/events", {
          path: { run_id: data.runId },
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
    }
  );

// The most steps that one read of the API gives, and how many reads one page view makes.
const RUN_STEPS_LIMIT = 100;
const RUN_STEPS_READS = 5;

const fetchRunSteps = createServerFn({ method: "GET" })
  .validator((data: { runId: string }) => data)
  .middleware([authMiddleware])
  // @ts-expect-error tsgo cannot resolve createServerFn handler generics
  .handler(async ({ context, data }): Promise<PaginatedResponse<RunStep>> => {
    await requireActiveProjectAccess(context);
    const steps: RunStep[] = [];
    let cursor: string | undefined;
    // One at a time: each page names the next one.
    for (let read = 0; read < RUN_STEPS_READS; read++) {
      const page: PaginatedResponse<RunStep> = await runWithSentryReport(
        apiEffect("GET", "/v2/runs/{run_id}/steps", {
          path: { run_id: data.runId },
          query: { limit: RUN_STEPS_LIMIT, cursor },
        })
      );
      steps.push(...page.data);
      cursor = page.next_cursor ?? undefined;
      if (!(page.has_more && cursor)) {
        return { data: steps, has_more: false };
      }
    }
    return { data: steps, has_more: true, next_cursor: cursor };
  });

const fetchRunGraph = createServerFn({ method: "GET" })
  .validator((data: { runId: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<RunGraph> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/runs/{run_id}/graph", {
        path: { run_id: data.runId },
      })
    );
  });

/** The two values of a run that can be downloaded. */
export type RunValueName = "payload" | "result";

const RUN_VALUE_PATHS = {
  payload: "/v2/runs/{run_id}/payload",
  result: "/v2/runs/{run_id}/result",
} as const satisfies Record<RunValueName, ApiPath<"GET">>;

const fetchRunValue = createServerFn({ method: "GET" })
  .validator((data: { runId: string; name: RunValueName }) => ({
    runId: data.runId,
    name: data.name === "result" ? ("result" as const) : ("payload" as const),
  }))
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Response> => {
    await requireActiveProjectAccess(context);
    const value = await runWithSentryReport(
      apiDownloadEffect(RUN_VALUE_PATHS[data.name], {
        path: { run_id: data.runId },
      })
    );
    return passDownload(value);
  });

const replayRunFn = createServerFn({ method: "POST" })
  .validator((data: { runId: string; from: ReplayFrom }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Run> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("POST", "/v2/runs/{run_id}/replay", {
          path: { run_id: data.runId },
          body: data.from,
        })
      );
    }
  );

const cancelRunFn = createServerFn({ method: "POST" })
  .validator((data: { runId: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/runs/{run_id}/cancel", {
        path: { run_id: data.runId },
      })
    );
  });

export const runsQueryOptions = (search?: RunsSearch) =>
  queryOptions({
    queryKey: queryKeys.runs.list(search).queryKey,
    queryFn: () => fetchRuns({ data: search ?? {} }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const runQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.runs.detail(id).queryKey,
    queryFn: () => fetchRun({ data: { id } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    retry: RUN_DETAIL_RETRY_COUNT,
    retryDelay: runDetailRetryDelay,
  });

export const runEventsQueryOptions = (runId: string) =>
  queryOptions({
    queryKey: queryKeys.runs.events(runId).queryKey,
    queryFn: () => fetchRunEvents({ data: { runId } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    retry: RUN_DETAIL_RETRY_COUNT,
    retryDelay: runDetailRetryDelay,
  });

export const runStepsQueryOptions = (runId: string) =>
  queryOptions({
    queryKey: queryKeys.runs.steps(runId).queryKey,
    queryFn: () => fetchRunSteps({ data: { runId } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    retry: RUN_DETAIL_RETRY_COUNT,
    retryDelay: runDetailRetryDelay,
  });

/** The graph of a pipeline run. A run of another kind has none. */
export const runGraphQueryOptions = (runId: string) =>
  queryOptions({
    queryKey: [...queryKeys.runs.steps(runId).queryKey, "graph"],
    queryFn: () => fetchRunGraph({ data: { runId } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    retry: RUN_DETAIL_RETRY_COUNT,
    retryDelay: runDetailRetryDelay,
  });

/** Saves the payload or the result of a run as a file. */
export const useDownloadRunValue = () =>
  useMutation({
    mutationKey: ["runs", "download"],
    mutationFn: async (data: { runId: string; name: RunValueName }) => {
      const response = await fetchRunValue({ data });
      await saveFile(response, `run-${data.runId}-${data.name}.json`);
    },
    onError: (_error, data) => {
      toast.error(`Failed to download the ${data.name}. Try again.`);
    },
  });

/** Starts a new run for the run. The run that is replayed stays as it is. */
export const useReplayRun = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["runs", "replay"],
    mutationFn: async (data: { run_id: string; from?: ReplayFrom }) =>
      (await replayRunFn({
        data: { runId: data.run_id, from: data.from ?? { from: "start" } },
      })) as Run,
    onSuccess: (_data, variables) => {
      toast.success("Replay started.");
      getPostHog()?.capture("run_replayed", {
        run_id: variables.run_id,
        from: variables.from?.from ?? "start",
      });
    },
    onError: (err, variables) => {
      toast.error("Failed to replay run.");
      getPostHog()?.capture("mutation_error", {
        action: "run_replayed",
        error_message: err instanceof Error ? err.message : "Unknown error",
        run_id: variables.run_id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.dlq._def });
    },
  });
};

export const useCancelRun = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["runs", "cancel"],
    mutationFn: (data: { run_id: string }) =>
      cancelRunFn({ data: { runId: data.run_id } }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("run_canceled", { run_id: variables.run_id });
    },
    onMutate: async (data) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.runs._def });

      const previousDetail = queryClient.getQueryData<Run>(
        queryKeys.runs.detail(data.run_id).queryKey
      );

      queryClient.setQueryData<Run>(
        queryKeys.runs.detail(data.run_id).queryKey,
        (old) => (old ? { ...old, status: "canceled" as const } : old)
      );

      queryClient.setQueriesData<PaginatedResponse<RunSummary>>(
        { queryKey: queryKeys.runs.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.map((run) =>
                  run.id === data.run_id
                    ? { ...run, status: "canceled" as const }
                    : run
                ),
              }
            : old
      );

      return { previousDetail };
    },
    onError: (_err, data, context) => {
      toast.error("Failed to cancel run.");
      if (context?.previousDetail) {
        queryClient.setQueryData(
          queryKeys.runs.detail(data.run_id).queryKey,
          context.previousDetail
        );
      }
      getPostHog()?.capture("mutation_error", {
        action: "run_canceled",
        error_message: _err instanceof Error ? _err.message : "Unknown error",
        run_id: data.run_id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};
