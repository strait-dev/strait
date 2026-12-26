import { Skeleton } from "@setluca/ui/components/skeleton";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { RelativeTime } from "@/components/common/relative-time";
import {
  DurationScale,
  RunDuration,
} from "@/components/run-history/run-duration";
import { RunMarks } from "@/components/run-history/run-marks";
import type { PaginatedResponse, RunSummary } from "@/hooks/api/types";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { RunLink } from "./run-target";

const LISTED_RUNS = 5;
const MARKED_RUNS = 30;

/** The newest runs, one line each. */
export function RunRows({ runs }: { runs: RunSummary[] }) {
  const listed = runs.slice(0, LISTED_RUNS);
  if (listed.length === 0) {
    return <p className="text-muted-foreground text-sm">No runs yet.</p>;
  }
  return (
    <DurationScale runs={listed}>
      <ul className="@container/run-rows divide-y">
        {listed.map((run) => (
          <li className="flex items-center gap-x-3 py-2.5 text-sm" key={run.id}>
            <span className="@max-xs/run-rows:w-24 w-28 shrink-0">
              <StatusBadge status={run.status} />
            </span>
            <span className="min-w-0 truncate">
              <RunLink id={run.id} />
            </span>
            <span className="ml-auto @max-xs/run-rows:hidden text-xs">
              <RunDuration run={run} />
            </span>
            <span className="@max-xs/run-rows:ml-auto w-16 shrink-0 text-right text-muted-foreground text-xs">
              <RelativeTime value={run.created_at} />
            </span>
          </li>
        ))}
      </ul>
    </DurationScale>
  );
}

/** The newest runs of a job, a pipeline or a workflow, for a sheet. */
export function RecentRuns({ targetId }: { targetId: string }) {
  const {
    data: answer,
    isError,
    isPending,
  } = useQuery({
    ...runsQueryOptions({ target_id: targetId, limit: MARKED_RUNS }),
    // The runs of the target shown before must not stand in for these.
    placeholderData: undefined,
  });

  if (isPending) {
    return <Skeleton className="h-16 w-full rounded-lg" />;
  }
  if (isError) {
    return (
      <p className="text-muted-foreground text-sm">
        The runs could not be loaded.
      </p>
    );
  }
  const runs = (answer as PaginatedResponse<RunSummary>).data;
  return (
    <div className="flex flex-col gap-3">
      {runs.length > 0 ? (
        <RunMarks
          className="h-14"
          label={`Last ${runs.length} runs`}
          markClassName="max-w-3 flex-1"
          runs={runs}
        />
      ) : null}
      <RunRows runs={runs} />
    </div>
  );
}
