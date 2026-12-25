import { expect, it } from "vitest";
import type { Schedule } from "@/hooks/api/types";
import { soonestSchedules } from "../soonest-schedules";

const schedule = (id: string, fields: Partial<Schedule>) =>
  ({ id, ...fields }) as Schedule;

it("lists the schedules that fire next, without the paused and the ended", () => {
  const next = soonestSchedules([
    schedule("late", { next_fire_at: "2026-01-02T00:00:00Z" }),
    schedule("paused", {
      next_fire_at: "2026-01-01T00:00:00Z",
      paused_at: "2025-12-31T00:00:00Z",
    }),
    schedule("ended", {}),
    // The same moment as 23:00 UTC of the day before, whatever its text looks like.
    schedule("soon", { next_fire_at: "2026-01-02T00:30:00+01:30" }),
  ]);
  expect(next.map(({ id }) => id)).toEqual(["soon", "late"]);
});
