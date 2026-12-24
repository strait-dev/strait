import { Alert, AlertDescription } from "@setluca/ui/components/alert";
import { Badge } from "@setluca/ui/components/badge";
import type { Schedule } from "@/hooks/api/types";

/** Starts the name of a schedule that the code of the customer declares. */
export const CODE_SCHEDULE_PREFIX = "code:";

/** Marks a schedule that the code declares, and nothing else. */
export function CodeScheduleBadge({ schedule }: { schedule: Schedule }) {
  return schedule.declared_in_code ? (
    <Badge variant="secondary-light">From your code</Badge>
  ) : null;
}

/** Says what a deploy does to a schedule that the code declares. */
export function CodeScheduleNotice({ className }: { className?: string }) {
  return (
    <Alert className={className}>
      <AlertDescription>
        This schedule comes from your code. The next deploy sets its time, time
        zone, overlap rule and input again. If it is paused, it stays paused.
      </AlertDescription>
    </Alert>
  );
}

/** What deleting a schedule does. */
export function deleteScheduleText(schedule: Schedule | undefined): string {
  const text =
    "It starts no more runs. Runs that it started stay, with its name.";
  return schedule?.declared_in_code
    ? `${text} If your code still has it, the next deploy creates it again.`
    : text;
}
