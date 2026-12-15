import { toast } from "@strait/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import { z } from "zod/v4";
import type {
  Approval,
  ApprovalAnswer,
  ApprovalState,
  ListParams,
  PaginatedResponse,
} from "@/hooks/api/types";
import { membersQueryOptions } from "@/hooks/auth/use-member";
import { queryKeys } from "@/hooks/query-keys";
import {
  DEFAULT_GC_TIME,
  DEFAULT_STALE_TIME,
  HIGH_CHURN_STALE_TIME,
  LIVE_REFETCH_INTERVAL,
} from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import { apiPath, apiRequest } from "@/lib/api-client.server";
import { apiErrorStatus } from "@/lib/api-error-status";
import { type ApprovalNames, isWaiting } from "@/lib/approvals";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

type ListApprovalsSearch = ListParams & {
  state?: ApprovalState;
  waiting?: boolean;
};

const NOTE_MAX_LENGTH = 2000;

// Each request names the person, and the API judges them by their own role. The
// dashboard's secret alone answers no approval.

const listApprovalsFn = createServerFn({ method: "GET" })
  .inputValidator((data: ListApprovalsSearch) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PaginatedResponse<Approval>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect<PaginatedResponse<Approval>>("/v1/approvals", {
        actorId: context.user.id,
        params: {
          state: data.state,
          waiting: data.waiting,
          limit: data.limit,
          cursor: data.cursor,
        },
      })
    );
  });

const getApprovalFn = createServerFn({ method: "GET" })
  .inputValidator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Approval> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect<Approval>(apiPath`/v1/approvals/${data.id}`, {
        actorId: context.user.id,
      })
    );
  });

const decideApprovalFn = createServerFn({ method: "POST" })
  .inputValidator((data: ApprovalAnswer & { id: string }) =>
    z
      .object({
        id: z.string().min(1),
        verdict: z.enum(["approve", "reject"]),
        reason_code: z.string().min(1),
        note: z.string().max(NOTE_MAX_LENGTH).optional(),
      })
      .parse(data)
  )
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Approval> => {
    await requireActiveProjectAccess(context);
    const { id, ...answer } = data;
    // A refusal, such as somebody else having answered first, is an expected
    // result that the page explains, so it is not reported.
    const decided = await apiRequest<{ approval: Approval }>(
      apiPath`/v1/approvals/${id}/decide`,
      { method: "POST", actorId: context.user.id, body: answer }
    );
    return decided.approval;
  });

const listRoleNamesFn = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<{ id: string; name: string }[]> => {
    await requireActiveProjectAccess(context);
    const roles = await runWithSentryReport(
      apiEffect<PaginatedResponse<{ id: string; name: string }>>("/v1/roles", {
        params: { limit: 100 },
      })
    );
    return roles.data.map(({ id, name }) => ({ id, name }));
  });

export const approvalsQueryOptions = (search: ListApprovalsSearch) =>
  queryOptions({
    queryKey: queryKeys.approvals.list(search).queryKey,
    queryFn: () => listApprovalsFn({ data: search }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    refetchInterval: LIVE_REFETCH_INTERVAL,
    placeholderData: keepPreviousData,
  });

/** An approval that waits is read again on a timer: somebody else may answer it. */
export const approvalQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.approvals.detail(id).queryKey,
    queryFn: () => getApprovalFn({ data: { id } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    refetchInterval: (query) =>
      query.state.data && isWaiting(query.state.data)
        ? LIVE_REFETCH_INTERVAL
        : false,
  });

export const approvalRolesQueryOptions = () =>
  queryOptions({
    queryKey: queryKeys.approvals.roles.queryKey,
    queryFn: () => listRoleNamesFn(),
    staleTime: DEFAULT_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
  });

/**
 * The names of the people and roles an approval can name. A name that could not be
 * loaded is missing from the maps, and the page shows the id.
 */
export const useApprovalNames = (
  organizationId: string | undefined
): ApprovalNames => {
  const { data: members } = useQuery({
    ...membersQueryOptions({ organizationId: organizationId ?? "" }),
    enabled: !!organizationId,
    throwOnError: false,
  });
  const { data: roles } = useQuery({
    ...approvalRolesQueryOptions(),
    throwOnError: false,
  });
  return {
    people: new Map(members?.map((m) => [m.userId, m.name || m.email])),
    roles: new Map(roles?.map((role) => [role.id, role.name])),
  };
};

/** Answers an approval. The API keeps the first answer and refuses a later one. */
export const useDecideApproval = (id: string) => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: ["approvals", "decide"],
    mutationFn: (answer: ApprovalAnswer) =>
      decideApprovalFn({ data: { id, ...answer } }),
    onSuccess: (approval, answer) => {
      queryClient.setQueryData(
        queryKeys.approvals.detail(id).queryKey,
        approval
      );
      toast.success(answer.verdict === "approve" ? "Approved." : "Rejected.");
      getPostHog()?.capture("approval_decided", {
        approval_id: id,
        verdict: answer.verdict,
        reason_code: answer.reason_code,
      });
    },
    onError: (error) => {
      getPostHog()?.capture("mutation_error", {
        action: "approval_decided",
        approval_id: id,
        status: apiErrorStatus(error),
      });
    },
    // Also after a refusal, so the page shows the answer that stands.
    onSettled: () =>
      queryClient.invalidateQueries({ queryKey: queryKeys.approvals._def }),
  });
};
