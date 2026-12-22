import {
  Item,
  ItemActions,
  ItemContent,
  ItemGroup,
  ItemTitle,
} from "@setluca/ui/components/item";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import { RelativeTime } from "@/components/common/relative-time";
import type { PaginatedResponse, RunSummary } from "@/hooks/api/types";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { RunLink } from "./run-target";

const SHOWN_RUNS = 5;

/** The newest runs of a job, a pipeline or a workflow. */
export function RecentRuns({ targetId }: { targetId: string }) {
  const {
    data: answer,
    isError,
    isPending,
  } = useQuery({
    ...runsQueryOptions({ target_id: targetId, limit: SHOWN_RUNS }),
    // The runs of the target shown before must not stand in for these.
    placeholderData: undefined,
  });

  if (isPending) {
    return <Skeleton className="h-10 w-full rounded-lg" />;
  }
  if (isError) {
    return (
      <p className="text-muted-foreground text-sm">
        The runs could not be loaded.
      </p>
    );
  }
  const runs = (answer as PaginatedResponse<RunSummary>).data;
  if (runs.length === 0) {
    return <p className="text-muted-foreground text-sm">No runs yet.</p>;
  }
  return (
    <ItemGroup className="gap-2">
      {runs.map((run) => (
        <Item key={run.id} size="xs" variant="outline">
          <ItemContent>
            <ItemTitle>
              <RunLink id={run.id} />
            </ItemTitle>
          </ItemContent>
          <ItemActions>
            <StatusBadge status={run.status} />
            <span className="text-muted-foreground text-sm">
              <RelativeTime value={run.created_at} />
            </span>
          </ItemActions>
        </Item>
      ))}
    </ItemGroup>
  );
}
