import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { queryKeys } from "@/hooks/query-keys";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type UsageLimit = NonNullable<
  ApiAnswer<"GET", "/v2/usage/meters">["limits"]
>[number];

/** Where the active project stands against each limit that its Strait sets. */
const fetchUsageLimits = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<UsageLimit[]> => {
    const projectId = await requireActiveProjectAccess(context);
    const { limits } = await runWithSentryReport(
      apiEffect("GET", "/v2/usage/meters", { query: { project_id: projectId } })
    );
    return limits ?? [];
  });

export const usageLimitsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.usage.limits.queryKey,
    queryFn: () => fetchUsageLimits(),
  });
