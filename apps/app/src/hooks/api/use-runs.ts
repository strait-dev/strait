import { toast } from "@strait/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  JobRun,
  ListParams,
  PaginatedResponse,
  RunEvent,
  RunSummary,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, HIGH_CHURN_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import { apiPath } from "@/lib/api-client.server";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectScope } from "@/middlewares/require-project-scope";

const RUN_DETAIL_RETRY_COUNT = 2;
const RUN_DETAIL_RETRY_BASE_MS = 1000;
const RUN_DETAIL_RETRY_MAX_MS = 3000;

const runDetailRetryDelay = (attempt: number) =>
  Math.min(RUN_DETAIL_RETRY_BASE_MS * attempt, RUN_DETAIL_RETRY_MAX_MS);

const fetchRuns = createServerFn({ method: "GET" })
  .inputValidator(
    (
      data: ListParams & {
        status?: string;
        job_id?: string;
        search?: string;
      }
    ) => data
  )
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<RunSummary>> => {
      await requireActiveProjectScope(context, "runs:read");
      return await runWithSentryReport(
        apiEffect<PaginatedResponse<RunSummary>>("/v1/runs", {
          params: {
            limit: data.limit,
            cursor: data.cursor,
            status: data.status,
            job_id: data.job_id,
            search: data.search,
          },
        })
      );
    }
  );

const fetchRun = createServerFn({ method: "GET" })
  .inputValidator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<JobRun> => {
      await requireActiveProjectScope(context, "runs:read");
      return await runWithSentryReport(
        apiEffect<JobRun>(apiPath`/v1/runs/${data.id}`)
      );
    }
  );

const fetchRunEvents = createServerFn({ method: "GET" })
  .inputValidator(
    (data: { runId: string; limit?: number; cursor?: string }) => data
  )
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<RunEvent>> => {
      await requireActiveProjectScope(context, "runs:read");
      return await runWithSentryReport(
        apiEffect<PaginatedResponse<RunEvent>>(
          apiPath`/v1/runs/${data.runId}/events`,
          {
            params: { limit: data.limit, cursor: data.cursor },
          }
        )
      );
    }
  );

/** The two values of a run that can be downloaded. */
export type RunValueName = "payload" | "result";

const RUN_VALUE_HEADERS = [
  "Content-Type",
  "Content-Length",
  "Content-Disposition",
  "X-Content-Type-Options",
  "Cache-Control",
];

// Passes the bytes through, without holding them in memory here.
const fetchRunValue = createServerFn({ method: "GET" })
  .inputValidator((data: { runId: string; name: RunValueName }) => ({
    runId: data.runId,
    name: data.name === "result" ? ("result" as const) : ("payload" as const),
  }))
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Response> => {
    await requireActiveProjectScope(context, "runs:read");
    const value = await runWithSentryReport(
      apiEffect<Response>(apiPath`/v1/runs/${data.runId}/${data.name}`, {
        responseType: "stream",
      })
    );
    const headers = new Headers();
    for (const name of RUN_VALUE_HEADERS) {
      const sent = value.headers.get(name);
      if (sent) {
        headers.set(name, sent);
      }
    }
    return new Response(value.body, { headers });
  });

const replayRunFn = createServerFn({ method: "POST" })
  .inputValidator((data: { runId: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<JobRun> => {
      await requireActiveProjectScope(context, "runs:write");
      return await runWithSentryReport(
        apiEffect<JobRun>(apiPath`/v1/runs/${data.runId}/replay`, {
          method: "POST",
        })
      );
    }
  );

const cancelRunFn = createServerFn({ method: "POST" })
  .inputValidator((data: { runId: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectScope(context, "runs:write");
    return await runWithSentryReport(
      apiEffect<void>(apiPath`/v1/runs/${data.runId}`, { method: "DELETE" })
    );
  });

type RunsSearchParams = ListParams & {
  status?: string;
  job_id?: string;
  search?: string;
};

export const runsQueryOptions = (search?: RunsSearchParams) =>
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

/** Saves the payload or the result of a run as a file. */
export const useDownloadRunValue = () =>
  useMutation({
    mutationKey: ["runs", "download"],
    mutationFn: async (data: { runId: string; name: RunValueName }) => {
      const response = await fetchRunValue({ data });
      const url = URL.createObjectURL(await response.blob());
      try {
        const link = document.createElement("a");
        link.href = url;
        link.download = `run-${data.runId}-${data.name}.json`;
        link.click();
      } finally {
        URL.revokeObjectURL(url);
      }
    },
    onError: (_error, data) => {
      toast.error(`Failed to download the ${data.name}. Try again.`);
    },
  });

export const useRetryRun = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["runs", "retry"],
    mutationFn: (data: { run_id: string }) =>
      replayRunFn({ data: { runId: data.run_id } }),
    onMutate: async (data) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.runs._def });

      const previousDetail = queryClient.getQueryData<JobRun>(
        queryKeys.runs.detail(data.run_id).queryKey
      );
      const previousLists = queryClient.getQueriesData<
        PaginatedResponse<RunSummary>
      >({ queryKey: queryKeys.runs.list._def });

      queryClient.setQueryData<JobRun>(
        queryKeys.runs.detail(data.run_id).queryKey,
        (old) => (old ? { ...old, status: "queued" as const } : old)
      );

      queryClient.setQueriesData<PaginatedResponse<RunSummary>>(
        { queryKey: queryKeys.runs.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.map((run) =>
                  run.id === data.run_id
                    ? { ...run, status: "queued" as const }
                    : run
                ),
              }
            : old
      );

      return { previousDetail, previousLists };
    },
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("run_retried", { run_id: variables.run_id });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to retry run.");
      if (context?.previousDetail) {
        queryClient.setQueryData(
          queryKeys.runs.detail(variables.run_id).queryKey,
          context.previousDetail
        );
      }
      if (context?.previousLists) {
        for (const [key, list] of context.previousLists) {
          queryClient.setQueryData(key, list);
        }
      }
      getPostHog()?.capture("mutation_error", {
        action: "run_retried",
        error_message: err instanceof Error ? err.message : "Unknown error",
        run_id: variables.run_id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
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

      const previousDetail = queryClient.getQueryData<JobRun>(
        queryKeys.runs.detail(data.run_id).queryKey
      );

      queryClient.setQueryData<JobRun>(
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
