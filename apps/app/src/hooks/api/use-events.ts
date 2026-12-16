import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type {
  EventTrigger,
  ListParams,
  PaginatedResponse,
} from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectScope } from "@/middlewares/require-project-scope";

const fetchEvents = createServerFn({ method: "GET" })
  .inputValidator(
    (
      data: ListParams & {
        status?: string;
        pipeline_run_id?: string;
        source_type?: string;
      }
    ) => data
  )
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<EventTrigger>> => {
      await requireActiveProjectScope(context, "jobs:read");
      return await runWithSentryReport(
        apiEffect<PaginatedResponse<EventTrigger>>("/v1/events", {
          params: {
            limit: data.limit,
            cursor: data.cursor,
            status: data.status,
            pipeline_run_id: data.pipeline_run_id,
            source_type: data.source_type,
          },
        })
      );
    }
  );

export const eventsQueryOptions = (
  search?: ListParams & {
    status?: string;
    pipeline_run_id?: string;
    source_type?: string;
  }
) =>
  queryOptions({
    queryKey: queryKeys.events.list(search).queryKey,
    queryFn: () => fetchEvents({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

/** How many events the active project keeps stored, against its stored_events limit. */
export type EventStorage = {
  stored: number;
  /** Null when the project has no limit. */
  limit: number | null;
  /** New events are refused with 429 until older ones are deleted. */
  full: boolean;
};

const fetchEventStorage = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<EventStorage> => {
    await requireActiveProjectScope(context, "jobs:read");
    return await runWithSentryReport(
      apiEffect<EventStorage>("/v1/events/storage")
    );
  });

export const eventStorageQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.events.storage.queryKey,
    queryFn: () => fetchEventStorage(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });
