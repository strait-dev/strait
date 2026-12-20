/**
 * Project costs query hook.
 *
 * Fetches per-project cost breakdown for the current calendar month from
 * `GET /v2/organizations/{organization_id}/usage-by-project`. Used by the usage page and the dashboard cost card.
 */

import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { queryKeys } from "@/hooks/query-keys";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveOrgAdmin } from "@/middlewares/require-access";

/** Server function to fetch per-project cost breakdown. */
const getProjectCostsServerFn = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async (ctx) => {
    const orgId = await requireActiveOrgAdmin(ctx.context);

    const now = new Date();
    const fromDate = `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, "0")}-01`;
    const toDate = `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, "0")}-${String(now.getUTCDate()).padStart(2, "0")}`;

    const costs = await runWithSentryReport(
      apiEffect("GET", "/v2/organizations/{organization_id}/usage-by-project", {
        path: { organization_id: orgId },
        query: { from: fromDate, to: toDate },
      })
    );
    return costs.data;
  });

/**
 * Query options for per-project cost breakdown in the current calendar month.
 *
 * @returns TanStack Query options for `["usage", "projectCosts"]`.
 */
export const projectCostsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.usage.projectCosts.queryKey,
    queryFn: () => getProjectCostsServerFn(),
  });
