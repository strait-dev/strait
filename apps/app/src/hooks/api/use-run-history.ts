import { queryOptions } from "@tanstack/react-query";
import { createServerFn } from "@tanstack/react-start";
import type { HistoryRun } from "@/components/run-history/history";
import type { RunKind } from "@/hooks/api/types";
import { queryKeys } from "@/hooks/query-keys";
import { DEFAULT_GC_TIME, HIGH_CHURN_STALE_TIME } from "@/hooks/utils";
import { apiEffect, runWithSentryReport } from "@/lib/effect-api.server";
import { authMiddleware } from "@/middlewares/auth";
import { requireActiveProjectAccess } from "@/middlewares/require-access";

/** The newest runs of one kind, or the newest runs that schedules started. */
export type HistorySource = RunKind | "schedule";

/** A run, with the id of the row that it belongs to. */
type OwnedRun = HistoryRun & { owner: string };

type RunHistoryPage = {
  /** False when these are all the runs there are, so a row without one never ran. */
  hasMore: boolean;
  runs: OwnedRun[];
};

/** The most runs that one read of the API gives. */
const HISTORY_LIMIT = 100;

const fetchRunHistory = createServerFn({ method: "GET" })
  .validator((data: { source: HistorySource }) => data)
  .middleware([authMiddleware])
  .handler(async ({ context, data }): Promise<RunHistoryPage> => {
    await requireActiveProjectAccess(context);
    const page = await runWithSentryReport(
      apiEffect("GET", "/v2/runs", {
        query:
          data.source === "schedule"
            ? { limit: HISTORY_LIMIT, triggered_by: "cron" }
            : { limit: HISTORY_LIMIT, kind: data.source },
      })
    );
    // Only what the marks draw goes to the browser: this page is read again each time a run changes.
    return {
      hasMore: page.has_more,
      runs: page.data.flatMap((run) => {
        const owner =
          data.source === "schedule" ? run.schedule_id : run.target.id;
        return owner
          ? [
              {
                id: run.id,
                status: run.status,
                created_at: run.created_at,
                started_at: run.started_at,
                finished_at: run.finished_at,
                error: run.error,
                owner,
              },
            ]
          : [];
      }),
    };
  });

/** One request for a whole list, whatever the number of its rows. */
export const runHistoryQueryOptions = (source: HistorySource) =>
  queryOptions({
    // Under the runs, so that a run that changes also moves the marks.
    queryKey: [...queryKeys.runs._def, "history", source],
    queryFn: () => fetchRunHistory({ data: { source } }),
    staleTime: HIGH_CHURN_STALE_TIME,
    gcTime: DEFAULT_GC_TIME,
    throwOnError: false,
  });
