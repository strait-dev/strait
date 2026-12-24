import {
  Card,
  CardAction,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@setluca/ui/components/table";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import InlineError from "@/components/common/inline-error";
import { RelativeTime } from "@/components/common/relative-time";
import { RunningFor } from "@/components/dashboard/running-for";
import { useRunTargetNames } from "@/components/dashboard/use-run-target-names";
import type { PaginatedResponse, RunSummary } from "@/hooks/api/types";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { formatDuration } from "@/lib/format";
import { ActivityIcon } from "@/lib/icons";
import { shortRunId } from "@/lib/run-id";
import { RUN_KIND_LABELS } from "@/lib/status";

const SHOWN_RUNS = 8;

export const recentRunsQueryOptions = () =>
  runsQueryOptions({ limit: SHOWN_RUNS, top_level: true });

/** The newest runs. A run that comes in fades in on top, and one that runs counts up. */
const RecentRunsTable = () => {
  const { data, isError, isPending, refetch } = useQuery(
    recentRunsQueryOptions()
  );
  return (
    <Card className="min-w-0">
      <CardHeader>
        <CardTitle>Recent runs</CardTitle>
        <CardAction>
          <Link
            className="rounded-sm text-muted-foreground text-sm hover:text-foreground hover:underline"
            to="/app/runs"
          >
            All runs
          </Link>
        </CardAction>
      </CardHeader>
      <CardContent className="px-0">
        {isPending ? (
          <Skeleton aria-hidden="true" className="mx-4 h-80" />
        ) : null}
        {isError ? (
          <div className="px-4">
            <InlineError
              message="The recent runs could not be loaded."
              onRetry={() => refetch()}
            />
          </div>
        ) : null}
        {data ? (
          <Runs runs={(data as PaginatedResponse<RunSummary>).data} />
        ) : null}
      </CardContent>
    </Card>
  );
};

function Runs({ runs }: { runs: RunSummary[] }) {
  const nameOf = useRunTargetNames();
  if (runs.length === 0) {
    return (
      <div className="py-8">
        <ChartEmptyState
          icon={ActivityIcon}
          message="No runs yet. Trigger a job to see it here."
        />
      </div>
    );
  }
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead className="ps-4">Name</TableHead>
          <TableHead>Status</TableHead>
          <TableHead className="hidden text-end sm:table-cell">
            Duration
          </TableHead>
          <TableHead className="pe-4 text-end sm:pe-2">Started</TableHead>
          <TableHead className="hidden pe-4 text-end sm:table-cell">
            Run ID
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {runs.map((run) => (
          <TableRow
            className="starting:bg-muted starting:opacity-0 transition-[opacity,background-color] duration-(--duration-slow)"
            key={run.id}
          >
            <TableCell className="ps-4">
              <div className="flex max-w-32 flex-col sm:max-w-96 sm:flex-row sm:items-baseline sm:gap-2">
                <Link
                  className="truncate rounded-sm font-medium hover:underline"
                  params={{ id: run.id }}
                  title={run.target.id}
                  to="/app/runs/$id"
                >
                  {nameOf(run.target)}
                </Link>
                <span className="shrink-0 text-muted-foreground text-xs">
                  {RUN_KIND_LABELS[run.kind]}
                </span>
              </div>
            </TableCell>
            <TableCell>
              <StatusBadge status={run.status} />
            </TableCell>
            <TableCell className="hidden text-end tabular-nums sm:table-cell">
              {run.status === "running" && run.started_at ? (
                <RunningFor since={run.started_at} />
              ) : (
                <Duration run={run} />
              )}
            </TableCell>
            <TableCell className="pe-4 text-end text-muted-foreground sm:pe-2">
              <RelativeTime value={run.created_at} />
            </TableCell>
            <TableCell className="hidden pe-4 text-end sm:table-cell">
              <Link
                className="rounded-sm font-mono text-muted-foreground text-xs hover:text-foreground hover:underline"
                params={{ id: run.id }}
                title={run.id}
                to="/app/runs/$id"
              >
                {shortRunId(run.id)}
              </Link>
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

/** Only a run that ended has a duration. One that waits or retries would seem to count while nothing runs. */
const Duration = ({ run }: { run: RunSummary }) =>
  run.started_at && run.finished_at ? (
    formatDuration(run.started_at, run.finished_at)
  ) : (
    <span className="text-muted-foreground">
      <span aria-hidden="true">-</span>
      <span className="sr-only">Not known</span>
    </span>
  );

export default RecentRunsTable;
