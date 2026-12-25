import type { Schedule } from "@/hooks/api/types";

const SHOWN = 4;

/** The schedules that start something next, the soonest first. */
export function soonestSchedules(schedules: Schedule[]): Schedule[] {
  return schedules
    .filter(({ next_fire_at, paused_at }) => next_fire_at && !paused_at)
    .sort(
      (a, b) =>
        Date.parse(a.next_fire_at ?? "") - Date.parse(b.next_fire_at ?? "")
    )
    .slice(0, SHOWN);
}
