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
  StoredEvent,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import type { ApiAnswer, ApiRequestBody } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

const fetchEvents = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(
    async ({ context, data }): Promise<PaginatedResponse<StoredEvent>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/events", {
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
    }
  );

/** An event with what it did: the runs it started and the waits it ended. */
export type EventDetail = ApiAnswer<"GET", "/v2/events/{event_id}">;

const fetchEvent = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<EventDetail> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/events/{event_id}", {
          path: { event_id: data.id },
        })
      );
    }
  );

export type SendEventInput = Pick<
  ApiRequestBody<"POST", "/v2/events">,
  "source" | "key" | "payload" | "dedupe_key"
>;

const sendEventFn = createServerFn({ method: "POST" })
  .validator((data: SendEventInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(apiEffect("POST", "/v2/events", { body: data }));
  });

export const eventsQueryOptions = (search?: ListParams) =>
  queryOptions({
    queryKey: queryKeys.events.list(search).queryKey,
    queryFn: () => fetchEvents({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const eventQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.events.detail(id).queryKey,
    queryFn: () => fetchEvent({ data: { id } }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

export const useSendEvent = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["events", "send"],
    mutationFn: (data: SendEventInput) => sendEventFn({ data }),
    onSuccess: () => {
      toast.success("Event sent.");
      getPostHog()?.capture("event_sent");
    },
    onError: (err) => {
      toast.error("Failed to send event.");
      getPostHog()?.capture("mutation_error", {
        action: "event_sent",
        error_message: err instanceof Error ? err.message : "Unknown error",
      });
    },
    onSettled: () => {
      queryClient.invalidateQueries({ queryKey: queryKeys.events._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.waits._def });
      queryClient.invalidateQueries({ queryKey: queryKeys.runs._def });
    },
  });
};

/**
 * How many events the active project keeps stored, against its stored_events
 * limit. `limit` is null without one, and `full` means that the API refuses new
 * events with 429 until older ones are deleted.
 */
export type EventStorage = ApiAnswer<"GET", "/v2/events/storage">;

const fetchEventStorage = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<EventStorage> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(apiEffect("GET", "/v2/events/storage"));
  });

export const eventStorageQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.events.storage.queryKey,
    queryFn: () => fetchEventStorage(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });
