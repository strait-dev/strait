import { toast } from "@strait/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  PaginatedResponse,
  Pipeline,
  PipelineRun,
  PipelineStep,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import { apiPath } from "@/lib/api-client.server";
import {
  apiEffect,
  runWithFallback,
  runWithSentryReport,
} from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectScope } from "@/middlewares/require-project-scope";

export type CreatePipelineInput = {
  name: string;
  slug?: string;
  description?: string;
  enabled?: boolean;
  job_id: string;
};

function slugFromName(name: string) {
  const base = name
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48);
  const suffix = Math.random().toString(36).slice(2, 8);
  return `${base || "pipeline"}-${suffix}`;
}

const emptyPipelineStepsResponse: PaginatedResponse<PipelineStep> = {
  data: [],
  has_more: false,
};
const emptyPipelineVersionsResponse: PaginatedResponse<PipelineVersionSummary> =
  {
    data: [],
    has_more: false,
  };

type PipelineVersionSummary = {
  version_id?: string;
};

/** Normalize Strait API list responses, which may be raw arrays on older handlers. */
function dataFromPaginatedOrArray<T>(response: PaginatedResponse<T> | T[]) {
  return Array.isArray(response) ? response : response.data;
}

const fetchPipelines = createServerFn({ method: "GET" })
  .inputValidator(
    (data: { limit?: number; cursor?: string; search?: string }) => data
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PaginatedResponse<Pipeline>> => {
    await requireActiveProjectScope(context, "pipelines:read");
    return await runWithSentryReport(
      apiEffect<PaginatedResponse<Pipeline>>("/v1/pipelines", {
        params: {
          limit: data.limit,
          cursor: data.cursor,
          search: data.search,
        },
      })
    );
  });

const fetchPipeline = createServerFn({ method: "GET" })
  .inputValidator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Pipeline> => {
    await requireActiveProjectScope(context, "pipelines:read");
    return await runWithSentryReport(
      apiEffect<Pipeline>(apiPath`/v1/pipelines/${data.id}`)
    );
  });

const fetchPipelineSteps = createServerFn({ method: "GET" })
  .inputValidator((data: { pipelineId: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PipelineStep[]> => {
      await requireActiveProjectScope(context, "pipelines:read");
      const resp = await runWithFallback(
        apiEffect<PaginatedResponse<PipelineVersionSummary>>(
          apiPath`/v1/pipelines/${data.pipelineId}/versions`,
          { params: { limit: 1 } }
        ),
        emptyPipelineVersionsResponse
      );
      const versions = dataFromPaginatedOrArray(resp);
      if (versions.length > 0) {
        const latestVersion = versions[0];
        if (!latestVersion.version_id) {
          return [] as PipelineStep[];
        }
        const stepsResp = await runWithFallback(
          apiEffect<PaginatedResponse<PipelineStep>>(
            apiPath`/v1/pipelines/${data.pipelineId}/versions/${latestVersion.version_id}/steps`
          ),
          emptyPipelineStepsResponse
        );
        return dataFromPaginatedOrArray(stepsResp);
      }
      return [] as PipelineStep[];
    }
  );

const fetchPipelineRuns = createServerFn({ method: "GET" })
  .inputValidator(
    (data: { pipelineId: string; limit?: number; cursor?: string }) => data
  )
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<PipelineRun>> => {
      await requireActiveProjectScope(context, "pipelines:read");
      return await runWithSentryReport(
        apiEffect<PaginatedResponse<PipelineRun>>(
          apiPath`/v1/pipelines/${data.pipelineId}/runs`,
          { params: { limit: data.limit, cursor: data.cursor } }
        )
      );
    }
  );

const triggerPipelineFn = createServerFn({ method: "POST" })
  .inputValidator(
    (data: {
      pipelineId: string;
      payload?: unknown;
      tags?: Record<string, string>;
    }) => data
  )
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PipelineRun> => {
      await requireActiveProjectScope(context, "pipelines:trigger");
      return await runWithSentryReport(
        apiEffect<PipelineRun>(
          apiPath`/v1/pipelines/${data.pipelineId}/trigger`,
          {
            method: "POST",
            body: { payload: data.payload, tags: data.tags },
          }
        )
      );
    }
  );

const createPipelineFn = createServerFn({ method: "POST" })
  .inputValidator((data: CreatePipelineInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Pipeline> => {
    const projectId = await requireActiveProjectScope(
      context,
      "pipelines:write"
    );
    const response = await runWithSentryReport(
      apiEffect<Pipeline & { steps?: PipelineStep[] }>("/v1/pipelines", {
        method: "POST",
        body: {
          project_id: projectId,
          name: data.name,
          slug: data.slug || slugFromName(data.name),
          description: data.description,
          enabled: data.enabled,
          steps: [
            {
              job_id: data.job_id,
              step_ref: "step-1",
              step_type: "job",
            },
          ],
        },
      })
    );
    return response;
  });

const updatePipelineFn = createServerFn({ method: "POST" })
  .inputValidator((data: { id: string; enabled?: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Pipeline> => {
    await requireActiveProjectScope(context, "pipelines:write");
    const { id, ...body } = data;
    return await runWithSentryReport(
      apiEffect<Pipeline>(apiPath`/v1/pipelines/${id}`, {
        method: "PATCH",
        body,
      })
    );
  });

const deletePipelineFn = createServerFn({ method: "POST" })
  .inputValidator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectScope(context, "pipelines:write");
    return await runWithSentryReport(
      apiEffect<void>(apiPath`/v1/pipelines/${data.id}`, {
        method: "DELETE",
      })
    );
  });

type ListPipelinesInput = { limit?: number; cursor?: string; search?: string };

export const pipelinesQueryOptions = (search?: ListPipelinesInput | string) => {
  const params: ListPipelinesInput =
    typeof search === "string" ? { search } : (search ?? {});
  return queryOptions({
    queryKey: queryKeys.pipelines.list(params).queryKey,
    queryFn: () => fetchPipelines({ data: params }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });
};

export const pipelineQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.pipelines.detail(id).queryKey,
    queryFn: () => fetchPipeline({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const pipelineStepsQueryOptions = (pipelineId: string) =>
  queryOptions({
    queryKey: queryKeys.pipelines.steps(pipelineId).queryKey,
    queryFn: () => fetchPipelineSteps({ data: { pipelineId } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const pipelineRunsQueryOptions = (pipelineId: string) =>
  queryOptions({
    queryKey: queryKeys.pipelines.runs(pipelineId).queryKey,
    queryFn: () => fetchPipelineRuns({ data: { pipelineId } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useTriggerPipeline = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["pipelines", "trigger"],
    mutationFn: (params: { pipelineId: string; payload?: unknown }) =>
      triggerPipelineFn({ data: params }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("pipeline_triggered", {
        pipeline_id: variables.pipelineId,
      });
    },
    onError: (err, variables) => {
      toast.error("Failed to trigger pipeline.");
      getPostHog()?.capture("mutation_error", {
        action: "pipeline_triggered",
        error_message: err instanceof Error ? err.message : "Unknown error",
        pipeline_id: variables.pipelineId,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.pipelines._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};

export const useCreatePipeline = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["pipelines", "create"],
    mutationFn: async (data: CreatePipelineInput) =>
      (await createPipelineFn({ data })) as Pipeline,
    onSuccess: (pipeline) => {
      getPostHog()?.capture("pipeline_created", {
        pipeline_id: pipeline.id,
      });
    },
    onError: (err) => {
      getPostHog()?.capture("mutation_error", {
        action: "pipeline_created",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.pipelines._def });
    },
  });
};

export const useDeletePipeline = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["pipelines", "delete"],
    mutationFn: (id: string) => deletePipelineFn({ data: { id } }),
    onMutate: async (id) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.pipelines._def });
      const previousLists = queryClient.getQueriesData<
        PaginatedResponse<Pipeline>
      >({ queryKey: queryKeys.pipelines.list._def });

      queryClient.setQueriesData<PaginatedResponse<Pipeline>>(
        { queryKey: queryKeys.pipelines.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.filter((pipeline) => pipeline.id !== id),
              }
            : old
      );

      return { previousLists };
    },
    onSuccess: (_data, id) => {
      getPostHog()?.capture("pipeline_deleted", { pipeline_id: id });
    },
    onError: (err, variables, context) => {
      toast.error("Failed to delete pipeline.");
      if (context?.previousLists) {
        for (const [key, data] of context.previousLists) {
          queryClient.setQueryData(key, data);
        }
      }
      getPostHog()?.capture("mutation_error", {
        action: "pipeline_deleted",
        error_message: err instanceof Error ? err.message : "Unknown error",
        pipeline_id: variables,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.pipelines._def });
    },
  });
};

export const usePausePipeline = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["pipelines", "pause"],
    mutationFn: (params: { pipelineId: string }) =>
      updatePipelineFn({ data: { id: params.pipelineId, enabled: false } }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("pipeline_paused", {
        pipeline_id: variables.pipelineId,
      });
    },
    onMutate: async (params) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.pipelines._def });

      const previousDetail = queryClient.getQueryData<Pipeline>(
        queryKeys.pipelines.detail(params.pipelineId).queryKey
      );

      queryClient.setQueryData<Pipeline>(
        queryKeys.pipelines.detail(params.pipelineId).queryKey,
        (old) => (old ? { ...old, enabled: false } : old)
      );

      queryClient.setQueriesData<PaginatedResponse<Pipeline>>(
        { queryKey: queryKeys.pipelines.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.map((wf) =>
                  wf.id === params.pipelineId ? { ...wf, enabled: false } : wf
                ),
              }
            : old
      );

      return { previousDetail };
    },
    onError: (_err, params, context) => {
      toast.error("Failed to pause pipeline.");
      if (context?.previousDetail) {
        queryClient.setQueryData(
          queryKeys.pipelines.detail(params.pipelineId).queryKey,
          context.previousDetail
        );
      }
      getPostHog()?.capture("mutation_error", {
        action: "pipeline_paused",
        error_message: _err instanceof Error ? _err.message : "Unknown error",
        pipeline_id: params.pipelineId,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.pipelines._def });
    },
  });
};

export const useResumePipeline = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["pipelines", "resume"],
    mutationFn: (params: { pipelineId: string }) =>
      updatePipelineFn({ data: { id: params.pipelineId, enabled: true } }),
    onSuccess: (_data, variables) => {
      getPostHog()?.capture("pipeline_resumed", {
        pipeline_id: variables.pipelineId,
      });
    },
    onMutate: async (params) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.pipelines._def });

      const previousDetail = queryClient.getQueryData<Pipeline>(
        queryKeys.pipelines.detail(params.pipelineId).queryKey
      );

      queryClient.setQueryData<Pipeline>(
        queryKeys.pipelines.detail(params.pipelineId).queryKey,
        (old) => (old ? { ...old, enabled: true } : old)
      );

      queryClient.setQueriesData<PaginatedResponse<Pipeline>>(
        { queryKey: queryKeys.pipelines.list._def },
        (old) =>
          old
            ? {
                ...old,
                data: old.data.map((wf) =>
                  wf.id === params.pipelineId ? { ...wf, enabled: true } : wf
                ),
              }
            : old
      );

      return { previousDetail };
    },
    onError: (_err, params, context) => {
      toast.error("Failed to resume pipeline.");
      if (context?.previousDetail) {
        queryClient.setQueryData(
          queryKeys.pipelines.detail(params.pipelineId).queryKey,
          context.previousDetail
        );
      }
      getPostHog()?.capture("mutation_error", {
        action: "pipeline_resumed",
        error_message: _err instanceof Error ? _err.message : "Unknown error",
        pipeline_id: params.pipelineId,
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.pipelines._def });
    },
  });
};
