import { Card } from "@setluca/ui/components/card";
import { Link } from "@tanstack/react-router";
import { formatElapsed } from "@/components/run-history/history";
import { NamedTargetLink } from "@/components/run-history/target-names";
import { useNow } from "@/components/run-history/use-now";
import type { Schedule } from "@/hooks/api/types";
import { soonestSchedules } from "./soonest-schedules";

/** How long until a time, ticking. */
function Countdown({ to }: { to: string }) {
  const left = Date.parse(to) - useNow(true);
  return (
    <time className="tabular-nums" dateTime={to} suppressHydrationWarning>
      {left > 0 ? `in ${formatElapsed(left)}` : "starting now"}
    </time>
  );
}

const clockTime = (value: string, timeZone?: string) =>
  new Date(value).toLocaleString(undefined, {
    weekday: "short",
    day: "numeric",
    month: "short",
    hour: "numeric",
    minute: "2-digit",
    timeZone,
    timeZoneName: "short",
  });

/** What starts next on this page of schedules, over the list of them. */
export function NextRuns({ schedules }: { schedules: Schedule[] }) {
  const next = soonestSchedules(schedules);
  // With one schedule the list below says the same.
  if (next.length < 2) {
    return null;
  }
  return (
    <section aria-label="Next up" className="pb-4">
      <ol className="grid overflow-hidden rounded-lg border bg-card sm:grid-cols-2 lg:grid-cols-4">
        {next.map((schedule) => (
          <li
            className="flex min-w-0 flex-col gap-0.5 border-border not-first:border-t p-4 sm:not-first:border-t-0 sm:not-first:border-l"
            key={schedule.id}
          >
            <span className="text-lg">
              <Countdown to={schedule.next_fire_at ?? ""} />
            </span>
            <Link
              className="truncate text-sm hover:underline"
              params={{ id: schedule.id }}
              title={schedule.name}
              to="/app/schedules/$id"
            >
              {schedule.name}
            </Link>
            <span
              className="truncate text-muted-foreground text-xs"
              suppressHydrationWarning
            >
              {clockTime(schedule.next_fire_at ?? "")}
            </span>
          </li>
        ))}
      </ol>
    </section>
  );
}

/** When one schedule starts its target next. It leads the page of the schedule. */
export function NextRun({ schedule }: { schedule: Schedule }) {
  const { next_fire_at: next, paused_at: pausedAt } = schedule;
  const isOn = !!next && !pausedAt;
  return (
    <Card
      aria-label="Next run"
      className="flex-row flex-wrap items-end justify-between gap-x-10 gap-y-3 p-4 sm:p-6"
      role="region"
    >
      <div>
        <h2 className="text-muted-foreground text-sm">Next run</h2>
        <p className="font-medium text-4xl tracking-tight">
          {isOn ? <Countdown to={next} /> : null}
          {pausedAt ? "Paused" : null}
          {isOn || pausedAt ? null : "None"}
        </p>
        <p className="text-muted-foreground text-xs" suppressHydrationWarning>
          {isOn
            ? clockTime(next, schedule.timezone || undefined)
            : "It starts nothing until it is active again."}
        </p>
      </div>
      <div className="text-sm">
        <span className="text-muted-foreground">Starts </span>
        <span className="inline-block align-bottom">
          <NamedTargetLink run={schedule} />
        </span>
      </div>
    </Card>
  );
}
