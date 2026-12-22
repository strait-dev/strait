import { toast } from "@setluca/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  Job,
  JobHealthResponse,
  ListParams,
  PaginatedResponse,
  TriggeredJob,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiRequestBody } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

/**
 * What the job form sends. The API refuses a field that it does not have. The form never sends null, which a
 * PATCH takes to clear a field.
 */
export type JobMutationInput = NonNullFields<
  Pick<
    ApiRequestBody<"PATCH", "/v2/jobs/{job_id}">,
    | "name"
    | "slug"
    | "description"
    | "endpoint_url"
    | "max_attempts"
    | "timeout_secs"
    | "retry_strategy"
    | "dispatch_mode"
    | "queue_name"
    | "enabled"
  >
>;

type NonNullFields<T> = { [K in keyof T]: Exclude<T[K], null> };

export type CreateJobInput = JobMutationInput & {
  name: string;
};

export type UpdateJobInput = JobMutationInput & {
  id: string;
};

function slugFromName(name: string) {
  const base = name
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48);
  const suffix = Math.random().toString(36).slice(2, 8);
  return `${base || "job"}-${suffix}`;
}

const fetchJobs = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<Job>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/jobs", {
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
    }
  );

const fetchJob = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Job> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/jobs/{job_id}", { path: { job_id: data.id } })
      );
    }
  );

const triggerJobFn = createServerFn({ method: "POST" })
  .validator(
    (data: { id: string; payload?: unknown; priority?: number }) => data
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<TriggeredJob> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("POST", "/v2/jobs/{job_id}/trigger", {
        path: { job_id: data.id },
        body: { payload: data.payload, priority: data.priority },
      })
    );
  });

const createJobFn = createServerFn({ method: "POST" })
  .validator((data: CreateJobInput) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Job> => {
      const projectId = await requireActiveProjectAccess(context);
      const dispatchMode = data.dispatch_mode ?? "http";
      return await runWithSentryReport(
        apiEffect("POST", "/v2/jobs", {
          body: {
            project_id: projectId,
            name: data.name,
            slug: data.slug || slugFromName(data.name),
            description: data.description,
            endpoint_url:
              dispatchMode === "worker" ? undefined : data.endpoint_url,
            max_attempts: data.max_attempts,
            timeout_secs: data.timeout_secs,
            retry_strategy: data.retry_strategy,
            dispatch_mode: dispatchMode,
            queue_name: data.queue_name,
            enabled: data.enabled,
          },
        })
      );
    }
  );

const updateJobFn = createServerFn({ method: "POST" })
  .validator((data: UpdateJobInput) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Job> => {
      await requireActiveProjectAccess(context);
      const { id, ...body } = data;
      return await runWithSentryReport(
        apiEffect("PATCH", "/v2/jobs/{job_id}", {
          path: { job_id: id },
          body,
        })
      );
    }
  );

const deleteJobFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/jobs/{job_id}", { path: { job_id: data.id } })
    );
  });

const fetchJobHealth = createServerFn({ method: "GET" })
  .validator((data: { id: string; window?: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<JobHealthResponse> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/jobs/{job_id}/health", {
        path: { job_id: data.id },
        query: { window: data.window },
      })
    );
  });

const pauseJobFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; reason?: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Job> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("POST", "/v2/jobs/{job_id}/pause", {
          path: { job_id: data.id },
          body: { reason: data.reason },
        })
      );
    }
  );

const resumeJobFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<Job> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("POST", "/v2/jobs/{job_id}/resume", {
          path: { job_id: data.id },
        })
      );
    }
  );

export const jobsQueryOptions = (search?: ListParams) =>
  queryOptions({
    queryKey: queryKeys.jobs.list(search).queryKey,
    queryFn: () => fetchJobs({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const jobQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.jobs.detail(id).queryKey,
    queryFn: () => fetchJob({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const jobHealthQueryOptions = (id: string, window = "7d") =>
  queryOptions({
    queryKey: [...queryKeys.jobs.detail(id).queryKey, "health", window],
    queryFn: () => fetchJobHealth({ data: { id, window } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useTriggerJob = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["jobs", "trigger"],
    mutationFn: (data: { id: string; payload?: unknown }) =>
      triggerJobFn({ data }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("job_triggered", { job_id: variables.id });
    },
    onError: (err, variables) => {
      toast.error("Failed to trigger job.");
      getPostHog()?.capture("mutation_error", {
        action: "job_triggered",
        error_message: err instanceof Error ? err.message : "Unknown error",
        job_id: variables.id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};

export const useCreateJob = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["jobs", "create"],
    mutationFn: async (data: CreateJobInput) =>
      (await createJobFn({ data })) as Job,
    onSuccess: (job) => {
      getPostHog()?.capture("job_created", { job_id: job.id });
    },
    onError: (err) => {
      getPostHog()?.capture("mutation_error", {
        action: "job_created",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.schedules._def });
    },
  });
};

export const useUpdateJob = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["jobs", "update"],
    mutationFn: async (data: UpdateJobInput) =>
      (await updateJobFn({ data })) as Job,
    onSuccess: (job) => {
      getPostHog()?.capture("job_updated", { job_id: job.id });
    },
    onError: (err, variables) => {
      getPostHog()?.capture("mutation_error", {
        action: "job_updated",
        error_message: err instanceof Error ? err.message : "Unknown error",
        job_id: variables.id,
      });
    },
    onSettled: (_data, _err, variables) => {
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.schedules._def });
      if (variables?.id) {
        queryClient.invalidateQueries({
          queryKey: queryKeys.jobs.detail(variables.id).queryKey,
        });
      }
    },
  });
};

export const useDeleteJob = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["jobs", "delete"],
    mutationFn: (id: string) => deleteJobFn({ data: { id } }),
    onMutate: async (id) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.jobs._def });
      const previousLists = queryClient.getQueriesData<PaginatedResponse<Job>>({
        queryKey: queryKeys.jobs.list._def,
      });

      queryClient.setQueriesData<PaginatedResponse<Job>>(
        { queryKey: queryKeys.jobs.list._def },
        (old) =>
          old ? { ...old, data: old.data.filter((job) => job.id !== id) } : old
      );

      return { previousLists };
    },
    onSuccess: (_data, id) => {
      getPostHog()?.capture("job_deleted", { job_id: id });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to delete job.");
      if (context?.previousLists) {
        for (const [key, data] of context.previousLists) {
          queryClient.setQueryData(key, data);
        }
      }
      getPostHog()?.capture("mutation_error", {
        action: "job_deleted",
        error_message: err instanceof Error ? err.message : "Unknown error",
        job_id: variables,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.schedules._def });
    },
  });
};

export const usePauseJob = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["jobs", "pause"],
    mutationFn: (data: { id: string; reason?: string }) => pauseJobFn({ data }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("job_paused", { job_id: variables.id });
    },
    onMutate: async (data) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.jobs._def });

      const previousDetail = queryClient.getQueryData<Job>(
        queryKeys.jobs.detail(data.id).queryKey
      );

      queryClient.setQueryData<Job>(
        queryKeys.jobs.detail(data.id).queryKey,
        (old) => (old ? { ...old, paused_at: new Date().toISOString() } : old)
      );

      queryClient.setQueriesData<PaginatedResponse<Job>>(
        { queryKey: queryKeys.jobs.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.map((job) =>
                  job.id === data.id
                    ? { ...job, paused_at: new Date().toISOString() }
                    : job
                ),
              }
            : old
      );

      return { previousDetail };
    },
    onError: (_err, data, context) => {
      toast.error("Failed to pause job.");
      if (context?.previousDetail) {
        queryClient.setQueryData(
          queryKeys.jobs.detail(data.id).queryKey,
          context.previousDetail
        );
      }
      getPostHog()?.capture("mutation_error", {
        action: "job_paused",
        error_message: _err instanceof Error ? _err.message : "Unknown error",
        job_id: data.id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def });
    },
  });
};

export const useResumeJob = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["jobs", "resume"],
    mutationFn: (data: { id: string }) => resumeJobFn({ data }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("job_resumed", { job_id: variables.id });
    },
    onMutate: async (data) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.jobs._def });

      const previousDetail = queryClient.getQueryData<Job>(
        queryKeys.jobs.detail(data.id).queryKey
      );

      queryClient.setQueryData<Job>(
        queryKeys.jobs.detail(data.id).queryKey,
        (old) => (old ? { ...old, paused_at: undefined } : old)
      );

      queryClient.setQueriesData<PaginatedResponse<Job>>(
        { queryKey: queryKeys.jobs.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.map((job) =>
                  job.id === data.id ? { ...job, paused_at: undefined } : job
                ),
              }
            : old
      );

      return { previousDetail };
    },
    onError: (_err, data, context) => {
      toast.error("Failed to resume job.");
      if (context?.previousDetail) {
        queryClient.setQueryData(
          queryKeys.jobs.detail(data.id).queryKey,
          context.previousDetail
        );
      }
      getPostHog()?.capture("mutation_error", {
        action: "job_resumed",
        error_message: _err instanceof Error ? _err.message : "Unknown error",
        job_id: data.id,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs._def });
    },
  });
};
