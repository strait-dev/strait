import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Progress } from "@setluca/ui/components/progress";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { StatusBadge } from "@setluca/ui/components/status-badge";
import { useQuery } from "@tanstack/react-query";
import InlineError from "@/components/common/inline-error";
import { RelativeTime } from "@/components/common/relative-time";
import {
  type UsageLimit,
  usageLimitsQueryOptions,
} from "@/hooks/usage/use-usage-limits";
import { capitalize, formatMicroUsd } from "@/lib/format";

/** `runs_per_day` as "Runs per day". */
const limitName = (key: string) => capitalize(key.replaceAll("_", " "));

const COST_METER = /_cost$/;

/** An amount of a meter. Those of a cost are in microdollars. */
const amount = (meter: string, value: number) =>
  COST_METER.test(meter)
    ? formatMicroUsd(value)
    : value.toLocaleString("en-US");

function LimitRow({ limit }: { limit: UsageLimit }) {
  const name = limitName(limit.key);
  const percent =
    limit.limit > 0 ? Math.min((limit.used / limit.limit) * 100, 100) : 100;
  return (
    <li className="flex flex-col gap-2 py-4 first:pt-0 last:pb-0">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="flex items-center gap-2 font-medium text-sm">
          {name}
          {limit.remaining <= 0 ? (
            <StatusBadge label="Limit reached" status="failed" />
          ) : null}
        </span>
        <span className="text-sm tabular-nums">
          {amount(limit.meter, limit.used)} of{" "}
          {amount(limit.meter, limit.limit)}
        </span>
      </div>
      <Progress aria-label={name} value={percent} />
      <div className="flex flex-wrap justify-between gap-2 text-muted-foreground text-xs">
        <span>
          {amount(limit.meter, Math.max(limit.remaining, 0))} remaining
        </span>
        <span>
          Resets <RelativeTime value={limit.reset_at} />
        </span>
      </div>
    </li>
  );
}

/** Where the active project stands against its limits. */
export function ProjectLimits() {
  const { data, isError, isPending, refetch } = useQuery({
    ...usageLimitsQueryOptions(),
    throwOnError: false,
  });
  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>Limits</CardTitle>
        <CardDescription>
          Whoever runs this Strait sets the limits. At a limit, new work is
          refused until the period ends.
        </CardDescription>
      </CardHeader>
      <CardContent>
        {isError ? (
          <InlineError
            message="Unable to load the limits. Try again."
            onRetry={() => refetch()}
          />
        ) : null}
        {isPending ? <Skeleton className="h-16 w-full" /> : null}
        {data?.length === 0 ? (
          <p className="text-muted-foreground text-sm">
            This project has no usage limits.
          </p>
        ) : null}
        {data?.length ? (
          <ul className="divide-y">
            {data.map((limit) => (
              <LimitRow key={limit.key} limit={limit} />
            ))}
          </ul>
        ) : null}
      </CardContent>
    </Card>
  );
}
