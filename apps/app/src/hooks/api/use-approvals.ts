import { toast } from "@setluca/ui/components/toast";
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
  ApprovalStatus,
  ListParams,
  PaginatedResponse,
} from "@/hooks/api/types";
import { membersQueryOptions } from "@/hooks/auth/use-member";
import { queryKeys } from "@/hooks/query-keys";
import {
  DEFAULT_GC_TIME,
  DEFAULT_STALE_TIME,
  HIGH_CHURN_STALE_TIME,
} from "@/hooks/utils";
import { getPostHog } from "@/lib/analytics";
import { apiRequest } from "@/lib/api-client.server";
import { apiErrorStatus } from "@/lib/api-error-status";
import type { ApprovalNames } from "@/lib/approvals";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

type ListApprovalsSearch = ListParams & {
  status?: ApprovalStatus;
  waiting?: boolean;
};

const NOTE_MAX_LENGTH = 2000;

const listApprovalsFn = createServerFn({ method: "GET" })
  .validator((data: ListApprovalsSearch) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<PaginatedResponse<Approval>> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/approvals", {
        query: {
          status: data.status,
          waiting: data.waiting,
          limit: data.limit,
          cursor: data.cursor,
        },
      })
    );
  });

const getApprovalFn = createServerFn({ method: "GET" })
  .validator((data: { id: string }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Approval> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/approvals/{approval_id}", {
        path: { approval_id: data.id },
      })
    );
  });

const decideApprovalFn = createServerFn({ method: "POST" })
  .validator((data: ApprovalAnswer & { id: string }) =>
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
    const decided = await apiRequest(
      "POST",
      "/v2/approvals/{approval_id}/decide",
      { path: { approval_id: id }, body: answer }
    );
    return decided.approval;
  });

const listRoleNamesFn = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<{ id: string; name: string }[]> => {
    await requireActiveProjectAccess(context);
    const roles = await runWithSentryReport(
      apiEffect("GET", "/v2/roles", { query: { limit: 100 } })
    );
    return roles.data.map(({ id, name }) => ({ id, name }));
  });

export const approvalsQueryOptions = (search: ListApprovalsSearch) =>
  queryOptions({
    queryKey: queryKeys.approvals.list(search).queryKey,
    queryFn: () => listApprovalsFn({ data: search }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    placeholderData: keepPreviousData,
  });

export const approvalQueryOptions = (id: string) =>
  queryOptions({
    queryKey: queryKeys.approvals.detail(id).queryKey,
    queryFn: () => getApprovalFn({ data: { id } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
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
