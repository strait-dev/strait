/**
 * Anomaly detection configuration query and mutation hooks.
 *
 * Fetches and updates the organization's spending anomaly detection
 * thresholds from `GET` and `PATCH` of
 * `/v2/organizations/{organization_id}/anomaly-settings`.
 */

import {
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import z from "zod/v4";
import { queryKeys } from "@/hooks/query-keys";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveOrgAdmin } from "@/middlewares/require-access";

/** Server function to fetch the anomaly detection configuration. */
const getAnomalyConfigServerFn = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async (ctx) => {
    const orgId = await requireActiveOrgAdmin(ctx.context);

    return await runWithSentryReport(
      apiEffect("GET", "/v2/organizations/{organization_id}/anomaly-settings", {
        path: { organization_id: orgId },
      })
    );
  });

/**
 * Query options for the organization's anomaly detection thresholds.
 *
 * @returns TanStack Query options for `["usage", "anomalyConfig"]`.
 */
export const anomalyConfigQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.usage.anomalyConfig.queryKey,
    queryFn: () => getAnomalyConfigServerFn(),
  });

/** Input for the anomaly config update mutation. */
type SetConfigInput = {
  warningThreshold: number;
  criticalThreshold: number;
};

/** Server function to update the anomaly detection thresholds. */
const setAnomalyConfigServerFn = createServerFn({ method: "POST" })
  .validator((data: SetConfigInput) =>
    z
      .object({
        warningThreshold: z.number().gt(1),
        criticalThreshold: z.number().gt(1),
      })
      .refine((d) => d.criticalThreshold > d.warningThreshold, {
        message: "Critical threshold must be greater than warning threshold",
      })
      .parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ data, context }) => {
    const orgId = await requireActiveOrgAdmin(context);

    return await runWithSentryReport(
      apiEffect(
        "PATCH",
        "/v2/organizations/{organization_id}/anomaly-settings",
        {
          path: { organization_id: orgId },
          body: {
            warning_threshold: data.warningThreshold,
            critical_threshold: data.criticalThreshold,
          },
        }
      )
    );
  });

/**
 * Mutation hook for updating the anomaly detection thresholds.
 *
 * Invalidates both the anomaly config and anomaly alerts queries on settlement.
 *
 * @returns A TanStack Query mutation for anomaly config updates.
 */
export const useSetAnomalyConfig = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (params: SetConfigInput) =>
      setAnomalyConfigServerFn({ data: params }),
    onSettled: () => {
      queryClient.invalidateQueries({
        queryKey: queryKeys.usage.anomalyConfig.queryKey,
      });
      queryClient.invalidateQueries({
        queryKey: queryKeys.usage.anomalyAlerts.queryKey,
      });
    },
  });
};
