/**
 * Spending anomaly alerts query hook.
 *
 * Fetches active anomaly alerts from `GET /v2/organizations/{organization_id}/usage-anomalies`.
 * Anomaly alerts flag unusual spending patterns based on the org's
 * configured warning and critical thresholds.
 */

import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { queryKeys } from "@/hooks/query-keys";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveOrgAdmin } from "@/middlewares/require-access";

/** A single anomaly alert flagging unusual spending patterns. */
export type AnomalyAlert = ApiAnswer<
  "GET",
  "/v2/organizations/{organization_id}/usage-anomalies"
>["data"][number];

/** Server function to fetch active anomaly alerts. */
const getAnomalyAlertsServerFn = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async (ctx) => {
    const orgId = await requireActiveOrgAdmin(ctx.context);

    const alerts = await runWithSentryReport(
      apiEffect("GET", "/v2/organizations/{organization_id}/usage-anomalies", {
        path: { organization_id: orgId },
      })
    );
    return alerts.data;
  });

/**
 * Query options for spending anomaly alerts.
 *
 * @returns TanStack Query options for `["usage", "anomalyAlerts"]`.
 */
export const anomalyAlertsQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.usage.anomalyAlerts.queryKey,
    queryFn: () => getAnomalyAlertsServerFn(),
  });
