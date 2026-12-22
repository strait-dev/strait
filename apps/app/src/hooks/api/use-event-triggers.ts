import { toast } from "@setluca/ui/components/toast";
import {
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  EventSource,
  EventTrigger,
  PaginatedResponse,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiRequestBody } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const fetchEventTriggers = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context }): Promise<PaginatedResponse<EventTrigger>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(apiEffect("GET", "/v2/event-triggers"));
    }
  );

const fetchEventSources = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context }): Promise<PaginatedResponse<EventSource>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(apiEffect("GET", "/v2/event-sources"));
    }
  );

export type CreateEventTriggerInput = Pick<
  ApiRequestBody<"POST", "/v2/event-triggers">,
  "event_source_id" | "target" | "filter"
>;

const createEventTriggerFn = createServerFn({ method: "POST" })
  .validator((data: CreateEventTriggerInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("POST", "/v2/event-triggers", { body: data })
    );
  });

const setEventTriggerEnabledFn = createServerFn({ method: "POST" })
  .validator((data: { id: string; enabled: boolean }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("PATCH", "/v2/event-triggers/{event_trigger_id}", {
        path: { event_trigger_id: data.id },
        body: { enabled: data.enabled },
      })
    );
  });

const deleteEventTriggerFn = createServerFn({ method: "POST" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect("DELETE", "/v2/event-triggers/{event_trigger_id}", {
        path: { event_trigger_id: data.id },
      })
    );
  });

export const eventTriggersQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.eventTriggers.list.queryKey,
    queryFn: () => fetchEventTriggers(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const eventSourcesQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.eventSources.list.queryKey,
    queryFn: () => fetchEventSources(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useCreateEventTrigger = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["eventTriggers", "create"],
    mutationFn: (data: CreateEventTriggerInput) =>
      createEventTriggerFn({ data }),
    onSuccess: () => {
      toast.success("Event trigger created.");
      getPostHog()?.capture("event_trigger_created");
    },
    onError: (err) => {
      toast.error("Failed to create event trigger.");
      getPostHog()?.capture("mutation_error", {
        action: "event_trigger_created",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.eventTriggers._def });
    },
  });
};

export const useSetEventTriggerEnabled = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["eventTriggers", "enable"],
    mutationFn: (data: { id: string; enabled: boolean }) =>
      setEventTriggerEnabledFn({ data }),
    onSuccess: () => {
      getPostHog()?.capture("event_trigger_changed");
    },
    onError: (err) => {
      toast.error("Failed to change event trigger.");
      getPostHog()?.capture("mutation_error", {
        action: "event_trigger_changed",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.eventTriggers._def });
    },
  });
};

export const useDeleteEventTrigger = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["eventTriggers", "delete"],
    mutationFn: (data: { id: string }) => deleteEventTriggerFn({ data }),
    onSuccess: () => {
      toast.success("Event trigger deleted.");
      getPostHog()?.capture("event_trigger_deleted");
    },
    onError: (err) => {
      toast.error("Failed to delete event trigger.");
      getPostHog()?.capture("mutation_error", {
        action: "event_trigger_deleted",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.eventTriggers._def });
    },
  });
};
