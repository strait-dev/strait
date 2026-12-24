import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { statsQueryOptions } from "@/hooks/api/use-dashboard";
import { statusColor } from "@/lib/status-color";

const STATES = [
  { status: "running", label: "Running" },
  { status: "queued", label: "Queued" },
  { status: "scheduled", label: "Scheduled" },
] as const;

/** The runs that are not over yet, by where they are. */
export default function RightNowCard() {
  const { data: stats, isError } = useQuery(statsQueryOptions());
  return (
    <Card>
      <CardHeader>
        <CardTitle>Right now</CardTitle>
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
                    background: stats?.[status]
                      ? statusColor(status)
                      : "var(--chart-neutral)",
                  }}
                />
                <span className="flex-1">{label}</span>{" "}
                <span className="font-medium text-lg tabular-nums">
                  {stats?.[status].toLocaleString() ??
                    (isError ? (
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
