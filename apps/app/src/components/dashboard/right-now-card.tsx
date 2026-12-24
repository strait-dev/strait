import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import type { PaginatedResponse, RunSummary } from "@/hooks/api/types";
import { statsQueryOptions } from "@/hooks/api/use-dashboard";
import { runsQueryOptions } from "@/hooks/api/use-runs";
import { statusColor } from "@/lib/status-color";

const STATES = [
  { status: "running", label: "Running" },
  { status: "waiting", label: "Waiting" },
  { status: "queued", label: "Queued" },
  { status: "scheduled", label: "Scheduled" },
] as const;

const WAITING_LIMIT = 100;

/** The stats do not count the runs that wait for an event, an approval or a time, so they are read as a list. */
export const waitingRunsQueryOptions = () =>
  runsQueryOptions({ statuses: ["waiting"], limit: WAITING_LIMIT });

/** The runs that are not over yet, by where they are. */
export default function RightNowCard() {
  const { data: stats, isError } = useQuery(statsQueryOptions());
  const waiting = useQuery({
    ...waitingRunsQueryOptions(),
    throwOnError: false,
  }) as { data: PaginatedResponse<RunSummary> | undefined; isError: boolean };
  const waitingCount = waiting.data?.data.length;
  const countOf = (status: (typeof STATES)[number]["status"]) =>
    status === "waiting" ? waitingCount : stats?.[status];
  const textOf = (status: (typeof STATES)[number]["status"]) =>
    status === "waiting" && waiting.data?.has_more
      ? `${WAITING_LIMIT}+`
      : countOf(status)?.toLocaleString();
  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>Right now</CardTitle>
      </CardHeader>
      <CardContent>
        <ul className="-mx-2">
          {STATES.map(({ status, label }) => (
            <li key={status}>
              <Link
                className="flex min-h-10 items-center gap-2.5 rounded-md px-2 text-sm transition-colors duration-(--duration-instant) hover:bg-muted"
                search={{ status: [status], nested: true }}
                to="/app/runs"
              >
                <span
                  aria-hidden="true"
                  className={
                    status === "running" && stats?.running
                      ? "size-2 shrink-0 rounded-full motion-safe:animate-pulse"
                      : "size-2 shrink-0 rounded-full"
                  }
                  style={{
                    background: countOf(status)
                      ? statusColor(status)
                      : "var(--chart-neutral)",
                  }}
                />
                <span className="flex-1">{label}</span>{" "}
                <span className="font-medium text-lg tabular-nums">
                  {textOf(status) ??
                    ((status === "waiting" ? waiting.isError : isError) ? (
                      <span className="text-muted-foreground text-sm">n/a</span>
                    ) : (
                      <Skeleton className="h-5 w-8" />
                    ))}
                </span>
              </Link>
            </li>
          ))}
        </ul>
      </CardContent>
    </Card>
  );
}
