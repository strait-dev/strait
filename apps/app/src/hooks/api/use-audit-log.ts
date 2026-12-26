import { toast } from "@setluca/ui/components/toast";
import {
  keepPreviousData,
  queryOptions,
  useMutation,
} from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { ListParams, PaginatedResponse } from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { HIGH_CHURN_STALE_TIME } from "@/hooks/utils";
import type { ApiAnswer } from "@/lib/api/operations";
import { apiFailureHint } from "@/lib/api-error-status";
import { auditPeriod } from "@/lib/audit-log";
import {
  apiDownloadEffect,
  apiEffect,
  runWithSentryReport,
} from "@/lib/effect-api.server";
import { passDownload, saveFile } from "@/lib/save-file";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

export type AuditEvent = ApiAnswer<"GET", "/v2/audit-events">["data"][number];
export type AuditCheck = ApiAnswer<"GET", "/v2/audit-events/verify">;

export type AuditFilter = {
  days: number;
  person?: string;
  resource?: string;
};

const fetchAuditEvents = createServerFn({ method: "GET" })
  .validator((data: ListParams & AuditFilter) => data)
  .middleware([authMiddleware])
  .handler(
    // @ts-expect-error tsgo cannot resolve createServerFn handler generics
    async ({ context, data }): Promise<PaginatedResponse<AuditEvent>> => {
      await requireActiveProjectAccess(context);
      return await runWithSentryReport(
        apiEffect("GET", "/v2/audit-events", {
          query: {
            ...auditPeriod(data.days, new Date()),
            actor_id: data.person,
            resource_type: data.resource,
            limit: data.limit,
            cursor: data.cursor,
          },
        })
      );
    }
  );

const exportAuditEventsFn = createServerFn({ method: "GET" })
  .validator((data: AuditFilter) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<Response> => {
    await requireActiveProjectAccess(context);
    const file = await runWithSentryReport(
      apiDownloadEffect("/v2/audit-events/export", {
        query: {
          ...auditPeriod(data.days, new Date()),
          actor_id: data.person,
          resource_type: data.resource,
          format: "csv",
        },
      })
    );
    return passDownload(file);
  });

const checkAuditLogFn = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .handler(async ({ context }): Promise<AuditCheck> => {
    await requireActiveProjectAccess(context);
    return await runWithSentryReport(
      apiEffect("GET", "/v2/audit-events/verify")
    );
  });

export const auditEventsQueryOptions = (search: ListParams & AuditFilter) =>
  queryOptions({
    queryKey: queryKeys.auditLog.list(search).queryKey,
    queryFn: () => fetchAuditEvents({ data: search }),
    staleTime: HIGH_CHURN_STALE_TIME,
    placeholderData: keepPreviousData,
  });

/** Saves the entries that match the filter as a CSV file. */
export const useExportAuditLog = () =>
  useMutation({
    mutationKey: ["auditLog", "export"],
    mutationFn: async (data: AuditFilter) =>
      saveFile(await exportAuditEventsFn({ data }), "audit-log.csv"),
    onError: (error) =>
      toast.error("The audit log was not exported.", {
        description: apiFailureHint(error),
      }),
  });

/** Reads the whole log and tells whether an entry was changed or removed. */
export const useCheckAuditLog = () =>
  useMutation({
    mutationKey: ["auditLog", "check"],
    mutationFn: () => checkAuditLogFn(),
    onError: (error) =>
      toast.error("The audit log could not be checked.", {
        description: apiFailureHint(error),
      }),
  });
