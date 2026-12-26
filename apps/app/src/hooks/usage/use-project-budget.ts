/**
 * Project budget query and mutation hooks.
 *
 * Fetches and updates per-project monthly budgets from
 * `/v2/cost-budgets`. Project budgets allow teams to set
 * cost limits per project.
 */

import {
  queryOptions,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import z from "zod/v4";
import { queryKeys } from "@/hooks/query-keys";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireProjectAccess } from "@/middlewares/require-access";
import type { LimitAction } from "./types";

const PROJECT_SCOPE = "project";
const MONTH = "month";

/** The monthly budget of a project, with what it has spent. */
export type ProjectBudget = ApiAnswer<
  "GET",
  "/v2/cost-budgets"
>["data"][number];

const readProjectBudget = async (
  projectId: string
): Promise<ProjectBudget | null> => {
  const budgets = await runWithSentryReport(
    apiEffect("GET", "/v2/cost-budgets", {
      projectId,
      query: { scope: PROJECT_SCOPE, period: MONTH },
    })
  );
  return budgets.data[0] ?? null;
};

/** Input for the get budget server function. */
type GetBudgetInput = {
  projectId: string;
};

/** Server function to fetch a project's budget. */
const getProjectBudgetServerFn = createServerFn({ method: "GET" })
  .validator((data: GetBudgetInput) =>
    z.object({ projectId: z.string().min(1) }).parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const activeOrgId = (context as Record<string, unknown>)
      .activeOrganizationId as string | undefined;
    await requireProjectAccess(context.user.id, data.projectId, activeOrgId);

    return await readProjectBudget(data.projectId);
  });

/**
 * Query options for a project's monthly budget and current spend.
 *
 * Only enabled when a project ID is provided.
 *
 * @param projectId - The project to fetch the budget for.
 * @returns TanStack Query options for `["usage", "projectBudget", projectId]`.
 */
export const projectBudgetQueryOptions = (projectId: string) =>
  queryOptions({
    queryKey: queryKeys.usage.projectBudget(projectId).queryKey,
    queryFn: () => getProjectBudgetServerFn({ data: { projectId } }),
    enabled: !!projectId,
  });

/** Input for the set budget mutation. */
type SetBudgetInput = {
  projectId: string;
  /** Null removes the budget. */
  limitMicrousd: number | null;
  action: LimitAction;
};

/** Server function to update a project's budget. */
const setProjectBudgetServerFn = createServerFn({ method: "POST" })
  .validator((data: SetBudgetInput) =>
    z
      .object({
        projectId: z.string().min(1),
        limitMicrousd: z.number().int().positive().nullable(),
        action: z.enum(["reject", "notify"]),
      })
      .parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }) => {
    const activeOrgId = (context as Record<string, unknown>)
      .activeOrganizationId as string | undefined;
    await requireProjectAccess(context.user.id, data.projectId, activeOrgId);

    const budget = await readProjectBudget(data.projectId);
    if (data.limitMicrousd === null) {
      if (budget) {
        await runWithSentryReport(
          apiEffect("DELETE", "/v2/cost-budgets/{cost_budget_id}", {
            projectId: data.projectId,
            path: { cost_budget_id: budget.id },
          })
        );
      }
      return;
    }
    const limits = {
      limit_microusd: data.limitMicrousd,
      on_breach: data.action,
    };
    await runWithSentryReport(
      budget
        ? apiEffect("PATCH", "/v2/cost-budgets/{cost_budget_id}", {
            projectId: data.projectId,
            path: { cost_budget_id: budget.id },
            body: limits,
          })
        : apiEffect("POST", "/v2/cost-budgets", {
            projectId: data.projectId,
            body: { scope: PROJECT_SCOPE, period: MONTH, ...limits },
          })
    );
  });

/**
 * Mutation hook for setting a project's monthly budget.
 *
 * Invalidates both the project budget and project costs queries on settlement.
 *
 * @returns A TanStack Query mutation for project budget updates.
 */
export const useSetProjectBudget = () => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (params: SetBudgetInput) =>
      setProjectBudgetServerFn({ data: params }),
    onSettled: (_data, _err, variables) => {
      queryClient.invalidateQueries({
        queryKey: queryKeys.usage.projectBudget(variables.projectId).queryKey,
      });
      queryClient.invalidateQueries({
        queryKey: queryKeys.usage.projectCosts.queryKey,
      });
    },
  });
};
