import { toast } from "@setluca/ui/components/toast";
import {
  keepPreviousData,
  type QueryClient,
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  ListParams,
  PaginatedResponse,
  RunKind,
  Schedule,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiRequestBody } from "@/lib/api/operations";
import { apiErrorText } from "@/lib/api-error-status";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

type SchedulesSearch = ListParams & { target_id?: string; kind?: RunKind };

const fetchSchedules = createServerFn({ method: "GET" })
  .validator((data: SchedulesSearch) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<Schedule>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/schedules", {
          query: {
            limit: data.limit,
            cursor: data.cursor,
            target_id: data.target_id,
            kind: data.kind,
          },
        })
      );
    }
  );

const fetchSchedule = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  // @ts-expect-error tsgo cannot resolve createServerFn handler generics
  .handler(async ({ context, data }): Promise<Schedule> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/schedules/{schedule_id}", {
        path: { schedule_id: data.id },
      })
    );
  });

export type CreateScheduleInput = ApiRequestBody<"POST", "/v2/schedules">;
export type ChangeScheduleInput = ApiRequestBody<
  "PATCH",
  "/v2/schedules/{schedule_id}"
>;

const createScheduleFn = createServerFn({ method: "POST" })
  .validator((data: CreateScheduleInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/schedules", { body: data })
    );
  });

const changeScheduleFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; change: ChangeScheduleInput }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("PATCH", "/v2/schedules/{schedule_id}", {
        path: { schedule_id: data.id },
        body: data.change,
      })
    );
  });

const pauseScheduleFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; reason?: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/schedules/{schedule_id}/pause", {
        path: { schedule_id: data.id },
        body: { reason: data.reason },
      })
    );
  });

const resumeScheduleFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/schedules/{schedule_id}/resume", {
        path: { schedule_id: data.id },
      })
    );
  });

const deleteScheduleFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/schedules/{schedule_id}", {
        path: { schedule_id: data.id },
      })
    );
  });

export const schedulesQueryOptions = (search?: SchedulesSearch) =>
  queryOptions({
    queryKey: queryKeys.schedules.list(search).queryKey,
    queryFn: () => fetchSchedules({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const scheduleQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.schedules.detail(id).queryKey,
    queryFn: () => fetchSchedule({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

const readAgain = (queryClient: QueryClient) =>
  queryClient.invalidateQueries({ queryKey: queryKeys.schedules._def });

const reportFailure = (action: string, error: unknown) =>
  getPostHog()?.capture("mutation_error", {
    action,
    error_message: error instanceof Error ? error.message : "Unknown error",
  });

/** The form shows why a schedule was refused, so these two show no toast. */
export const useCreateSchedule = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["schedules", "create"],
    mutationFn: (data: CreateScheduleInput) => createScheduleFn({ data }),
    onSuccess: () => {
      toast.success("Schedule created.");
      getPostHog()?.capture("schedule_created");
    },
    onError: (error) => reportFailure("schedule_created", error),
    onSettled: () => readAgain(queryClient),
  });
};

export const useChangeSchedule = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["schedules", "change"],
    mutationFn: (data: { id: string; change: ChangeScheduleInput }) =>
      changeScheduleFn({ data }),
    onSuccess: () => {
      toast.success("Schedule saved.");
      getPostHog()?.capture("schedule_changed");
    },
    onError: (error) => reportFailure("schedule_changed", error),
    onSettled: () => readAgain(queryClient),
  });
};

export const usePauseSchedule = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["schedules", "pause"],
    mutationFn: (data: { id: string; reason?: string }) =>
      pauseScheduleFn({ data }),
    onSuccess: () => {
      getPostHog()?.capture("schedule_paused");
    },
    onError: (error) => {
      toast.error("Failed to pause schedule.");
      reportFailure("schedule_paused", error);
    },
    onSettled: () => readAgain(queryClient),
  });
};

export const useResumeSchedule = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["schedules", "resume"],
    mutationFn: (data: { id: string }) => resumeScheduleFn({ data }),
    onSuccess: () => {
      getPostHog()?.capture("schedule_resumed");
    },
    onError: (error) => {
      const why = apiErrorText(error);
      toast.error(
        why ? `Failed to resume schedule: ${why}` : "Failed to resume schedule."
      );
      reportFailure("schedule_resumed", error);
    },
    onSettled: () => readAgain(queryClient),
  });
};

export const useDeleteSchedule = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["schedules", "delete"],
    mutationFn: (data: { id: string }) => deleteScheduleFn({ data }),
    onSuccess: () => {
      toast.success("Schedule deleted.");
      getPostHog()?.capture("schedule_deleted");
    },
    onError: (error) => {
      toast.error("Failed to delete schedule.");
      reportFailure("schedule_deleted", error);
    },
    onSettled: () => readAgain(queryClient),
  });
};
