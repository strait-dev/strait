import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse, Wait } from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

type WaitsSearch = ListParams & { status?: string; run_id?: string };

const fetchWaits = createServerFn({ method: "GET" })
  .validator((data: WaitsSearch) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<Wait>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/waits", {
          query: {
            limit: data.limit,
            cursor: data.cursor,
            status: data.status,
            run_id: data.run_id,
          },
        })
      );
    }
  );

export const waitsQueryOptions = (search?: WaitsSearch) =>
  queryOptions({
    queryKey: queryKeys.waits.list(search).queryKey,
    queryFn: () => fetchWaits({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });
