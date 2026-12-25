import { Badge } from "@setluca/ui/components/badge";
import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import InlineError from "@/components/common/inline-error";
import type { TargetChoice } from "@/components/common/target-fields";
import { CodeScheduleBadge } from "@/components/schedules/code-schedule";
import {
  NextFire,
  ScheduleStatus,
} from "@/components/schedules/schedule-status";
import type { PaginatedResponse, Schedule } from "@/hooks/api/types";
import { schedulesQueryOptions } from "@/hooks/api/use-schedules";

/** A target has at most 100 schedules, so one page holds them all. */
const ALL_OF_A_TARGET = 100;

type TargetSchedulesProps = {
  canCreate: boolean;
  /** A schedule to leave out, for the page of that schedule. */
  except?: string;
  target: TargetChoice;
  title?: string;
};

/** The schedules that start one job or one pipeline. */
export function TargetSchedules({
  canCreate,
  except,
  target,
  title = "Schedules",
}: TargetSchedulesProps) {
  const { data, isError, refetch } = useQuery({
    ...schedulesQueryOptions({
      target_id: target.id,
      kind: target.kind,
      limit: ALL_OF_A_TARGET,
    }),
    throwOnError: false,
  }) as {
    data: PaginatedResponse<Schedule> | undefined;
    isError: boolean;
    refetch: () => void;
  };
  const schedules = (data?.data ?? []).filter(({ id }) => id !== except);
  return (
    <Card>
      <CardHeader className="flex flex-row items-center justify-between pb-3">
        <CardTitle level={2}>{title}</CardTitle>
        {canCreate ? (
          <Button
            render={
              <Link
                search={{ create: "1", kind: target.kind, target: target.id }}
                to="/app/schedules"
              />
            }
            variant="outline"
          >
            Create schedule
          </Button>
        ) : null}
      </CardHeader>
      <CardContent>
        {isError ? (
          <InlineError
            message="The schedules could not be read"
            onRetry={refetch}
          />
        ) : null}
        {data || isError ? null : <Skeleton className="h-5 w-48" />}
        {data && schedules.length === 0 ? (
          <p className="text-muted-foreground text-sm">
            {except ? "No other schedule." : "No schedule starts it."}
          </p>
        ) : null}
        <ul className="divide-y">
          {schedules.map((schedule) => (
            <li
              className="flex flex-wrap items-center gap-3 py-2 text-sm"
              key={schedule.id}
            >
              <Link
                className="hover:underline"
                params={{ id: schedule.id }}
                to="/app/schedules/$id"
              >
                {schedule.name}
              </Link>
              <Badge className="font-mono" variant="secondary-light">
                {schedule.cron}
              </Badge>
              <ScheduleStatus schedule={schedule} />
              <CodeScheduleBadge schedule={schedule} />
              <span className="ml-auto text-muted-foreground">
                <NextFire schedule={schedule} />
              </span>
            </li>
          ))}
        </ul>
      </CardContent>
    </Card>
  );
}
