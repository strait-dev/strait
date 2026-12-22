import { keepPreviousData, queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse } from "@/hooks/api/types";
import { useResourceMutation } from "@/hooks/api/use-resource-mutation";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, DEFAULT_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type Deployment = ApiAnswer<"GET", "/v2/deployments">["data"][number];

/** Both make a deployment the active one. They differ in what the history says. */
export type DeploymentMove = "promote" | "rollback";

const MOVE_PATHS = {
  promote: "/v2/deployments/{deployment_id}/promote",
  rollback: "/v2/deployments/{deployment_id}/rollback",
} as const satisfies Record<DeploymentMove, string>;

const fetchDeployments = createServerFn({ method: "GET" })
  .validator((data: ListParams) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<Deployment>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/deployments", {
          query: { limit: data.limit, cursor: data.cursor },
        })
      );
    }
  );

type MoveInput = { id: string; environment: string; move: DeploymentMove };

const moveDeploymentFn = createServerFn({ method: "POST" })
  .validator((data: MoveInput) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<void> => {
    await requireActiveProjectAccess(context);
    await runWithSentryReport(
      apiEffect(
        "POST",
        data.move === "rollback" ? MOVE_PATHS.rollback : MOVE_PATHS.promote,
        {
          path: { deployment_id: data.id },
          body: { environment: data.environment },
        }
      )
    );
  });

export const deploymentsQueryOptions = (search?: ListParams) =>
  queryOptions({
    queryKey: queryKeys.deployments.list(search).queryKey,
    queryFn: () => fetchDeployments({ data: search ?? {} }),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const useMoveDeployment = () =>
  useResourceMutation({
    event: "deployment_moved",
    mutate: (data: MoveInput) => moveDeploymentFn({ data }),
    // A deployment with a bundle writes jobs, pipelines and schedules too.
    keys: [
      queryKeys.deployments._def,
      queryKeys.jobs._def,
      queryKeys.pipelines._def,
      queryKeys.schedules._def,
    ],
    done: "The deployment is active.",
    failed: "The deployment did not become active.",
  });
