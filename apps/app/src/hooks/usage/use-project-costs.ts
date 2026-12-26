/**
 * Project costs query hook.
 *
 * Fetches per-project cost breakdown for the current calendar month from
 * `GET /v2/organizations/{organization_id}/usage-by-project`. Used by the usage page and the dashboard cost card.
 */

import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { queryKeys } from "@/hooks/query-keys";
import { getAuthPool } from "@/lib/auth.server";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { ensureProjectTable } from "@/lib/project-handler";
import { publicId } from "@/lib/public-id";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveOrgAdmin } from "@/middlewares/require-access";

/** Names each cost after its project. A project that is gone keeps its id. */
export function withProjectNames<
  Cost extends { name: string; project_id: string },
>(costs: Cost[], projects: { id: string; name: string }[]): Cost[] {
  const names = new Map(
    projects.map(({ id, name }) => [publicId("prj", id), name])
  );
  return costs.map((cost) => ({
    ...cost,
    name: names.get(publicId("prj", cost.project_id)) ?? cost.name,
  }));
}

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
    // The API knows the cost of a project, and the dashboard knows its name.
    const authPool = getAuthPool();
    await ensureProjectTable(authPool);
    const { rows } = await authPool.query<{ id: string; name: string }>(
      "SELECT id, name FROM project WHERE organization_id = $1",
      [orgId]
    );
    return withProjectNames(costs.data ?? [], rows);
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
